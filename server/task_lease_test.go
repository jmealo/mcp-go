package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/mcp"
)

// gateStore blocks Create until release is closed, and counts writes.
type gateStore struct {
	TaskStore
	entered chan struct{}
	release chan struct{}
	updates atomic.Int64
	gets    atomic.Int64
}

func (g *gateStore) Create(ctx context.Context, rec TaskRecord) (TaskRecord, error) {
	if g.entered != nil {
		close(g.entered)
		<-g.release
	}
	return g.TaskStore.Create(ctx, rec)
}

func (g *gateStore) Update(ctx context.Context, rec TaskRecord) (TaskRecord, error) {
	g.updates.Add(1)
	return g.TaskStore.Update(ctx, rec)
}

func (g *gateStore) Get(ctx context.Context, id string) (TaskRecord, error) {
	g.gets.Add(1)
	return g.TaskStore.Get(ctx, id)
}

// blockingTool runs until its context ends and reports each start and stop.
func blockingTool(started, stopped *atomic.Int64) ToolHandlerFunc {
	return func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		started.Add(1)
		<-ctx.Done()
		stopped.Add(1)
		return nil, ctx.Err()
	}
}

// A renew that takes the held set while a Create is in flight must not see
// the task: its record may not exist yet, and reading it back as missing
// would stop a task that is about to be stored. Once Create returns, it is
// held.
func TestHeldTasks_SkipsTaskWhoseCreateIsInFlight(t *testing.T) {
	store := &gateStore{TaskStore: NewMemoryTaskStore(nil), entered: make(chan struct{}), release: make(chan struct{})}
	s := durableServer(store)
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))

	idc := make(chan string, 1)
	go func() { idc <- startLegacyTask(t, s, "work") }()
	<-store.entered

	owner, held := s.HeldTasks()
	assert.NotEmpty(t, owner)
	assert.Empty(t, held, "a task whose Create has not returned is not held")
	s.tasksMu.RLock()
	assert.Len(t, s.tasks, 1, "the entry is already inserted locally")
	s.tasksMu.RUnlock()

	close(store.release)
	id := <-idc
	_, held = s.HeldTasks()
	assert.Equal(t, []string{id}, held)
	_, err := store.Get(context.Background(), id)
	require.NoError(t, err)
}

func TestHeldTasks_LeavesOutCompletedAndDropped(t *testing.T) {
	store := NewMemoryTaskStore(nil)
	s := durableServer(store)
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))
	s.AddTool(taskTool("quick"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("ok"), nil
	})
	running := startLegacyTask(t, s, "work")
	dropped := startLegacyTask(t, s, "work")
	done := startLegacyTask(t, s, "quick")
	waitLocalTerminal(t, s, done)
	require.True(t, s.StopLocalTask(dropped, "test"))

	owner, held := s.HeldTasks()
	assert.Equal(t, []string{running}, held)
	assert.Equal(t, s.taskOwner, owner)
}

// StopLocalTask stops the handler and drops the entry without touching the
// store; a local tasks/result then reads the store.
func TestStopLocalTask_StopsWithoutStoreAccess(t *testing.T) {
	store := &gateStore{TaskStore: NewMemoryTaskStore(nil)}
	s := durableServer(store)
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))
	id := startLegacyTask(t, s, "work")
	require.Eventually(t, func() bool { return started.Load() == 1 }, 5*time.Second, time.Millisecond)

	// Another server finishes the task in the store.
	rec, err := store.TaskStore.Get(context.Background(), id)
	require.NoError(t, err)
	applyTerminal(&rec, mcp.TaskStatusCompleted, "", time.Now())
	rec.Result = []byte(`{"content":[{"type":"text","text":"from B"}]}`)
	rec.Owner = "other"
	_, err = store.TaskStore.Update(context.Background(), rec)
	require.NoError(t, err)

	updates, gets := store.updates.Load(), store.gets.Load()
	assert.True(t, s.StopLocalTask(id, "lease_lost"))
	require.Eventually(t, func() bool { return stopped.Load() == 1 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, updates, store.updates.Load(), "no store write")
	assert.Equal(t, gets, store.gets.Load(), "no store read")
	assert.False(t, s.StopLocalTask(id, "again"), "a dropped task is not stopped twice")
	assert.False(t, s.StopLocalTask("unknown", "x"))

	res, reqErr := s.handleTaskResult(t.Context(), 1, mcp.TaskResultRequest{Params: mcp.TaskResultParams{TaskId: id}})
	require.Nil(t, reqErr)
	assert.Equal(t, "from B", res.Content[0].(mcp.TextContent).Text, "the waiter reads the stored outcome")
}

func TestStopLocalTask_LeavesCompletedTask(t *testing.T) {
	s := durableServer(NewMemoryTaskStore(nil))
	s.AddTool(taskTool("quick"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("ok"), nil
	})
	id := startLegacyTask(t, s, "quick")
	waitLocalTerminal(t, s, id)
	assert.False(t, s.StopLocalTask(id, "lease_lost"))
	task, _, err := s.getTask(t.Context(), id)
	require.NoError(t, err)
	assert.Equal(t, mcp.TaskStatusCompleted, task.Status)
}

// A fence (admission off, then DropLocalTasks) racing many task starts: every
// start is refused or dropped, and no handler keeps running afterwards.
func TestDropLocalTasks_WithAdmissionLeavesNothingRunning(t *testing.T) {
	var fenced atomic.Bool
	errFenced := errors.New("fenced")
	store := NewMemoryTaskStore(nil)
	s := NewMCPServer("t", "1", WithTaskCapabilities(true, true, true), WithTasksExtension(), WithTaskStore(store),
		WithTaskAdmission(func(context.Context) error {
			if fenced.Load() {
				return errFenced
			}
			return nil
		}))
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))

	const n = 50
	var wg sync.WaitGroup
	var refused, created atomic.Int64
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ttl := int64(60_000)
			res, reqErr := s.handleToolCall(context.Background(), i, mcp.CallToolRequest{
				Params: mcp.CallToolParams{Name: "work", Task: &mcp.TaskParams{TTL: &ttl}},
			})
			if reqErr != nil {
				refused.Add(1)
				return
			}
			if _, ok := res.(*mcp.CreateTaskResult); ok {
				created.Add(1)
			} else {
				refused.Add(1)
			}
		}()
		if i == n/2 {
			fenced.Store(true)
			s.DropLocalTasks("self_fence")
		}
	}
	wg.Wait()
	assert.Positive(t, refused.Load(), "starts after the fence are refused")
	assert.Equal(t, int64(n), refused.Load()+created.Load())
	_, held := s.HeldTasks()
	assert.Empty(t, held, "nothing is held after the fence")
	require.Eventually(t, func() bool { return started.Load() == stopped.Load() }, 5*time.Second, time.Millisecond,
		"every handler that started has stopped")
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, started.Load(), stopped.Load(), "no handler starts after the fence")
}

func TestDropLocalTasks_CountsRunningTasks(t *testing.T) {
	s := durableServer(NewMemoryTaskStore(nil))
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))
	for range 3 {
		startLegacyTask(t, s, "work")
	}
	require.Eventually(t, func() bool { return started.Load() == 3 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, 3, s.DropLocalTasks("self_fence"))
	assert.Equal(t, 0, s.DropLocalTasks("self_fence"))
	require.Eventually(t, func() bool { return stopped.Load() == 3 }, 5*time.Second, time.Millisecond)
}

// With WithResumeSkipLocal, a task this server cannot run for a local reason
// is left untouched for another server; other causes still fail it.
func TestResumeSkipLocal(t *testing.T) {
	store := NewMemoryTaskStore(nil)
	ctx := context.Background()
	noTool := record(t, store, "no-tool", "missing_tool", mcp.TaskStatusWorking, `{"method":"tools/call","params":{"name":"missing_tool"}}`)
	local := record(t, store, "local", "work", mcp.TaskStatusWorking, `{"method":"tools/call","params":{"name":"work"}}`)
	permanent := record(t, store, "permanent", "work", mcp.TaskStatusWorking, `{"method":"tools/call","params":{"name":"work"}}`)
	waiting := record(t, store, "waiting", "work", mcp.TaskStatusInputRequired, `{"method":"tools/call","params":{"name":"work"}}`)

	s := NewMCPServer("t", "1", WithTaskCapabilities(true, true, true), WithTasksExtension(), WithTaskStore(store), WithResumeSkipLocal())
	s.AddTool(taskTool("work"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		t.Error("no task may run")
		return nil, nil
	})
	report, err := s.ResumeTasks(ctx, WithResumeContext(func(ctx context.Context, rec TaskRecord) (context.Context, error) {
		if rec.Task.TaskId == local {
			return nil, fmt.Errorf("caller read failed: %w", ErrResumeLocal)
		}
		return nil, errors.New("no stored caller")
	}))
	require.Error(t, err, "the local resume context error is reported")
	assert.ElementsMatch(t, []string{noTool, local}, report.Skipped)
	assert.ElementsMatch(t, []string{permanent, waiting}, report.Failed)
	for _, id := range []string{noTool, local} {
		rec, err := store.Get(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, mcp.TaskStatusWorking, rec.Task.Status, id)
		assert.EqualValues(t, 1, rec.Revision, "a skipped task is not written: %s", id)
	}
}

func TestResumeSkipLocal_AtLimitAndRefused(t *testing.T) {
	store := NewMemoryTaskStore(nil)
	id := record(t, store, "t1", "work", mcp.TaskStatusWorking, `{"method":"tools/call","params":{"name":"work"}}`)
	var refuse atomic.Bool
	refuse.Store(true)
	s := NewMCPServer("t", "1", WithTaskCapabilities(true, true, true), WithTasksExtension(), WithTaskStore(store),
		WithResumeSkipLocal(), WithMaxConcurrentTasks(1),
		WithTaskAdmission(func(context.Context) error {
			if refuse.Load() {
				return errors.New("fenced")
			}
			return nil
		}))
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))

	report, err := s.ResumeTasks(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{id}, report.Skipped, "refused by admission")
	rec, _ := store.Get(context.Background(), id)
	assert.EqualValues(t, 1, rec.Revision, "not claimed while refused")

	refuse.Store(false)
	other := startLegacyTask(t, s, "work") // fills the one slot
	report, err = s.ResumeTasks(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{id}, report.Skipped, "at the task limit")
	rec, _ = store.Get(context.Background(), id)
	assert.EqualValues(t, 1, rec.Revision, "not failed at the limit")

	// The dropped task's record is still working, so both compete for the
	// one free slot: one resumes, the other is skipped, neither fails.
	require.True(t, s.StopLocalTask(other, "test"))
	report, err = s.ResumeTasks(t.Context())
	require.NoError(t, err)
	assert.Len(t, report.Resumed, 1)
	assert.ElementsMatch(t, []string{id, other}, append(report.Resumed, report.Skipped...))
	assert.Empty(t, report.Failed)
}

// RefreshStoredTask applies a stored cancel as a cancel, and a claim by
// another server or a missing record as a stop.
func TestRefreshStoredTask(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryTaskStore(nil)
	s := durableServer(store)
	var started, stopped atomic.Int64
	s.AddTool(taskTool("work"), blockingTool(&started, &stopped))
	cancelled := startLegacyTask(t, s, "work")
	claimed := startLegacyTask(t, s, "work")
	gone := startLegacyTask(t, s, "work")
	untouched := startLegacyTask(t, s, "work")
	// A task stopped before its handler starts never runs it.
	require.Eventually(t, func() bool { return started.Load() == 4 }, 5*time.Second, time.Millisecond)

	b := durableServer(store)
	require.NoError(t, b.cancelTask(ctx, cancelled, false))
	rec, err := store.Get(ctx, claimed)
	require.NoError(t, err)
	rec.Owner = "other-server"
	_, err = store.Update(ctx, rec)
	require.NoError(t, err)
	require.NoError(t, store.Delete(ctx, gone))

	for _, id := range []string{cancelled, claimed, gone, untouched, "unknown"} {
		require.NoError(t, s.RefreshStoredTask(ctx, id), id)
	}
	task, _, err := s.getTask(ctx, cancelled)
	require.NoError(t, err)
	assert.Equal(t, mcp.TaskStatusCancelled, task.Status, "a stored cancel is adopted as a cancel")
	_, held := s.HeldTasks()
	assert.Equal(t, []string{untouched}, held)
	require.Eventually(t, func() bool { return stopped.Load() == 3 }, 5*time.Second, time.Millisecond)
}

func TestOwnershipLostHook(t *testing.T) {
	store := NewMemoryTaskStore(nil)
	var lost []string
	var mu sync.Mutex
	s := NewMCPServer("t", "1", WithTaskCapabilities(true, true, true), WithTasksExtension(), WithTaskStore(store),
		WithOwnershipLostHook(func(id string) { mu.Lock(); lost = append(lost, id); mu.Unlock() }))
	tick := make(chan struct{})
	errc := make(chan error, 1)
	s.AddTool(taskTool("work"), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		<-tick
		errc <- SetTaskResumeState(ctx, []byte(`1`))
		<-ctx.Done()
		return nil, ctx.Err()
	})
	id := startLegacyTask(t, s, "work")
	rec, err := store.Get(context.Background(), id)
	require.NoError(t, err)
	rec.Owner = "other-server"
	_, err = store.Update(context.Background(), rec)
	require.NoError(t, err)
	close(tick)
	assert.ErrorIs(t, <-errc, ErrTaskOwnershipLost)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{id}, lost)
}
