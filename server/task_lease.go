package server

import (
	"context"
	"errors"
	"slices"
)

// Exports for a store that leases tasks to the server running them, so that
// several servers can share one TaskStore (gisual-mcp OPS-2255). The lease
// policy (renew, fence, sweep) lives in the application; these give it what
// only the server knows (its owner ID, its local entries) and what only the
// server can do (stop a handler, refuse a task, skip a resume). All are
// opt-in: a server that uses none of them behaves as before.

// ErrResumeLocal marks a WithResumeContext error as local to this server
// (for example a store read that failed). With WithResumeSkipLocal such a
// task is skipped and left for another server; any other error fails it.
var ErrResumeLocal = errors.New("task cannot be resumed on this server now")

// WithTaskAdmission sets a check every new task must pass, and that a resume
// must pass before it runs a claimed task. A non-nil error refuses the task
// with that error. admit runs while the server holds its task lock, so it
// must not call back into the server; reading an atomic flag is the intended
// use. Because DropLocalTasks takes the same lock, a task is either refused
// or dropped by a DropLocalTasks that follows a change of admit's answer,
// never left running.
func WithTaskAdmission(admit func(context.Context) error) ServerOption {
	return func(s *MCPServer) { s.taskAdmission = admit }
}

// WithResumeSkipLocal makes ResumeTasks skip, not fail, a task it cannot run
// for a reason local to this server: the task limit, a tool not registered
// here, an admission refusal, or a WithResumeContext error that wraps
// ErrResumeLocal. Skipped tasks are reported in ResumeReport.Skipped and are
// not written, so another server (or a later resume) can take them. The one
// exception is an admission refusal that starts while the task is being
// claimed: that record keeps this server's Owner without running, so the
// store's lease must let another server claim it.
func WithResumeSkipLocal() ServerOption {
	return func(s *MCPServer) { s.resumeSkipLocal = true }
}

// WithOwnershipLostHook calls hook once for each running task whose store
// write found that another server had claimed it (ErrTaskOwnershipLost), when
// the task is stopped here. Such a task ran on two servers until that write.
// hook must not block.
func WithOwnershipLostHook(hook func(taskID string)) ServerOption {
	return func(s *MCPServer) { s.ownershipLostHook = hook }
}

// admitTask runs the WithTaskAdmission check; nil without one.
func (s *MCPServer) admitTask(ctx context.Context) error {
	if s.taskAdmission == nil {
		return nil
	}
	return s.taskAdmission(ctx)
}

// HeldTasks returns this server's owner ID (the Owner it writes in task
// records) and the IDs of the tasks it runs now, sorted. A task is held only
// once its record is committed: a task whose Create (or resume claim) has not
// returned has stored revision 0 and is left out, so a store that renews the
// held set never reads it back as missing. Completed and dropped tasks are
// left out.
func (s *MCPServer) HeldTasks() (owner string, ids []string) {
	s.tasksMu.RLock()
	defer s.tasksMu.RUnlock()
	ids = make([]string, 0, len(s.tasks))
	for id, e := range s.tasks {
		if e.completed || e.dropped || e.loadRevision() == 0 {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return s.taskOwner, ids
}

// StopLocalTask stops one running task here, with no store access: its
// handler is cancelled and its entry dropped, and local tasks/result waiters
// wake and read the task from the store. Use it when the store says this
// server no longer holds the task. It reports whether a running task was
// stopped; an unknown, completed or already dropped task is left alone.
func (s *MCPServer) StopLocalTask(taskID, reason string) bool {
	s.tasksMu.RLock()
	e := s.tasks[taskID]
	running := e != nil && !e.completed && !e.dropped
	s.tasksMu.RUnlock()
	if !running {
		return false
	}
	return s.dropEntry(e, "task store: task lease lost; stopping it here", "reason", reason)
}

// DropLocalTasks stops every task running here, with no store write, and
// returns how many it stopped. Use it to fence this server when it can no
// longer prove it holds its tasks; set WithTaskAdmission to refuse new tasks
// first, so none starts after the snapshot.
func (s *MCPServer) DropLocalTasks(reason string) int {
	s.tasksMu.RLock()
	entries := make([]*taskEntry, 0, len(s.tasks))
	for _, e := range s.tasks {
		if !e.completed && !e.dropped {
			entries = append(entries, e)
		}
	}
	s.tasksMu.RUnlock()
	n := 0
	for _, e := range entries {
		if s.dropEntry(e, "task store: this server stopped all its tasks", "reason", reason) {
			n++
		}
	}
	return n
}

// RefreshStoredTask re-reads one task this server runs and applies what the
// store says: a terminal record (a cancel or an outcome from another server)
// is adopted, a record another server claimed or that is gone stops the task
// here. A task this server does not run is left alone. Nil without a store.
func (s *MCPServer) RefreshStoredTask(ctx context.Context, taskID string) error {
	if s.taskStore == nil {
		return nil
	}
	s.tasksMu.RLock()
	e := s.tasks[taskID]
	running := e != nil && !e.completed && !e.dropped
	s.tasksMu.RUnlock()
	if !running {
		return nil
	}
	rec, err := s.taskStore.Get(ctx, taskID)
	switch {
	case recordGone(err):
		s.dropEntry(e, "task store: task record is gone; stopping it here")
	case err != nil:
		return storeFailure(err)
	case rec.Task.Status.IsTerminal():
		s.adoptTerminal(ctx, e, rec)
	case rec.Owner != s.taskOwner:
		s.dropLostTask(e)
	}
	return nil
}
