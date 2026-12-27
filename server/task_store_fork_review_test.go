package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/mcp"
)

// lostReplyStore commits one resume-state write and then reports an error, as
// a database does when its reply is lost after the commit.
type lostReplyStore struct {
	TaskStore
	lost atomic.Bool
}

func (l *lostReplyStore) Update(ctx context.Context, rec TaskRecord) (TaskRecord, error) {
	stored, err := l.TaskStore.Update(ctx, rec)
	if err == nil && len(rec.ResumeState) > 0 && l.lost.CompareAndSwap(false, true) {
		return TaskRecord{}, errors.New("connection reset after commit")
	}
	return stored, err
}

func TestTaskStore_OwnCommittedWriteIsNotOwnershipLoss(t *testing.T) {
	store := &lostReplyStore{TaskStore: NewMemoryTaskStore(nil)}
	var ownershipLost atomic.Int64
	s := NewMCPServer("t", "1", WithTaskCapabilities(true, true, true), WithTaskStore(store),
		WithOwnershipLostHook(func(string) { ownershipLost.Add(1) }))
	t.Cleanup(s.StopTaskStore)
	saveErr := make(chan error, 1)
	s.AddTool(taskTool("work"), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		saveErr <- SetTaskResumeState(ctx, json.RawMessage(`"step-1"`))
		return mcp.NewToolResultText("kept"), nil
	})
	id := startLegacyTask(t, s, "work")
	require.Error(t, <-saveErr, "the store reported the committed write as failed")

	rec := waitStored(t, store, id, func(r TaskRecord) bool { return r.Task.Status.IsTerminal() })
	assert.Equal(t, mcp.TaskStatusCompleted, rec.Task.Status)
	assert.Contains(t, string(rec.Result), "kept")
	assert.JSONEq(t, `"step-1"`, string(rec.ResumeState))
	assert.Zero(t, ownershipLost.Load())
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestTaskStore_StopLogsUnsavedOutcome(t *testing.T) {
	store := newGatedStore()
	logs := &syncBuffer{}
	s := durableServer(store)
	s.requestLogger = slog.New(slog.NewTextHandler(logs, nil))
	s.AddTool(taskTool("work"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("unsaved"), nil
	})
	id := startLegacyTask(t, s, "work")
	<-store.attempts
	s.StopTaskStore()
	assert.Eventually(t, func() bool {
		return bytes.Contains([]byte(logs.String()), []byte("outcome not saved before shutdown"))
	}, 5*time.Second, 5*time.Millisecond, logs.String())
	assert.Contains(t, logs.String(), id)
}

func TestTaskStore_ListKeepsSessionsApart(t *testing.T) {
	store := NewMemoryTaskStore(nil)
	s := durableServer(store)
	for id, session := range map[string]string{"mine": "sess-1", "other": "sess-2", "none": ""} {
		task := mcp.NewTask(id)
		_, err := store.Create(t.Context(), TaskRecord{Task: task, SessionID: session, ToolName: "work"})
		require.NoError(t, err)
	}
	list := func(ctx context.Context) []string {
		tasks, err := s.listTasks(ctx)
		require.NoError(t, err)
		var ids []string
		for _, task := range tasks {
			ids = append(ids, task.TaskId)
		}
		return ids
	}
	assert.Equal(t, []string{"none"}, list(t.Context()), "no session sees only tasks without one")
	assert.Equal(t, []string{"mine"}, list(s.WithContext(t.Context(), &fakeSession{sessionID: "sess-1"})))
}

func TestSSEShutdownBeforeStartKeepsTaskStoreRunning(t *testing.T) {
	s := durableServer(NewMemoryTaskStore(nil))
	t.Cleanup(s.StopTaskStore)
	require.NoError(t, NewSSEServer(s).Shutdown(t.Context()))
	assert.NoError(t, s.taskStoreCtx.Err())
}

func TestTaskStore_UpdateForAnotherServersTaskIsRefused(t *testing.T) {
	store := NewMemoryTaskStore(nil)
	s := durableServer(store)
	t.Cleanup(s.StopTaskStore)
	_, err := store.Create(t.Context(), TaskRecord{Task: mcp.NewTask("remote"), ToolName: "work", Owner: "other", Modern: true})
	require.NoError(t, err)
	ctx := WithRequestProtocolInfo(t.Context(), &RequestProtocolInfo{Modern: true, ProtocolVersion: mcp.ProtocolVersion20260728})
	_, reqErr := s.handleUpdateTask(ctx, 1, mcp.UpdateTaskRequest{Params: mcp.UpdateTaskParams{TaskId: "remote"}})
	require.NotNil(t, reqErr, "acknowledging would drop the answers")
	assert.Equal(t, mcp.INTERNAL_ERROR, reqErr.code)
}

// claimAfterReadStore runs claim between reading a record and returning it.
type claimAfterReadStore struct {
	TaskStore
	claim func()
	once  sync.Once
}

func (c *claimAfterReadStore) Get(ctx context.Context, id string) (TaskRecord, error) {
	rec, err := c.TaskStore.Get(ctx, id)
	c.once.Do(c.claim)
	return rec, err
}

func TestTaskStore_ResultWaitsOnTaskClaimedMeanwhile(t *testing.T) {
	inner := NewMemoryTaskStore(nil)
	first := durableServer(inner)
	t.Cleanup(first.StopTaskStore)
	first.AddTool(taskTool("work"), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	id := startLegacyTask(t, first, "work")

	store := &claimAfterReadStore{TaskStore: inner}
	second := durableServer(store)
	t.Cleanup(second.StopTaskStore)
	second.AddTool(taskTool("work"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("resumed"), nil
	})
	store.claim = func() {
		report, err := second.ResumeTasks(t.Context())
		assert.NoError(t, err)
		assert.Len(t, report.Resumed, 1)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	res, reqErr := second.handleTaskResult(ctx, 1, mcp.TaskResultRequest{Params: mcp.TaskResultParams{TaskId: id}})
	require.Nil(t, reqErr)
	raw, err := json.Marshal(res)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "resumed")
}

type failingGetStore struct{ TaskStore }

func (failingGetStore) Get(context.Context, string) (TaskRecord, error) {
	return TaskRecord{}, errors.New("database unavailable")
}

func TestTaskNotifications_FailedReadForSubscriberIsLogged(t *testing.T) {
	logs := &syncBuffer{}
	s := durableServer(failingGetStore{NewMemoryTaskStore(nil)})
	t.Cleanup(s.StopTaskStore)
	s.requestLogger = slog.New(slog.NewTextHandler(logs, nil))
	s.notifyMissedTaskStates(t.Context(), newListenSession(), []string{"unread"})
	assert.Contains(t, logs.String(), "database unavailable")
	assert.Contains(t, logs.String(), "unread")
}

func TestTaskStore_DroppedRunCannotOverwriteItsSuccessor(t *testing.T) {
	for name, sameServer := range map[string]bool{"reclaimed here": true, "claimed by another server": false} {
		t.Run(name, func(t *testing.T) {
			store := NewMemoryTaskStore(nil)
			block := func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			s := durableServer(store)
			t.Cleanup(s.StopTaskStore)
			s.AddTool(taskTool("work"), block)
			id := startLegacyTask(t, s, "work")
			s.tasksMu.RLock()
			old := s.tasks[id]
			s.tasksMu.RUnlock()

			successor := s
			if sameServer {
				require.True(t, s.StopLocalTask(id, "lease_lost"))
			} else {
				successor = durableServer(store)
				t.Cleanup(successor.StopTaskStore)
				successor.AddTool(taskTool("work"), block)
			}
			report, err := successor.ResumeTasks(t.Context())
			require.NoError(t, err)
			require.Len(t, report.Resumed, 1)

			for range 2 {
				_, err = s.storeWriteRetrying(old, func(r *TaskRecord) { r.Task.Status = mcp.TaskStatusFailed })
				require.ErrorIs(t, err, ErrTaskOwnershipLost)
			}
			rec, err := store.Get(t.Context(), id)
			require.NoError(t, err)
			assert.Equal(t, mcp.TaskStatusWorking, rec.Task.Status)
			assert.Equal(t, successor.taskOwner, rec.Owner)
		})
	}
}
