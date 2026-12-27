package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"

	"github.com/mark3labs/mcp-go/mcp"
)

// detailedTaskSnapshot builds the SEP-2663 detailed view of a task: the task
// fields plus the status-specific payload (result, error, or inputRequests),
// exactly what tasks/get returns for the task's current status. Callers own
// no locks when invoking it; it takes its own read snapshot.
//
// An encode error is returned rather than silently dropped so the tasks/get
// path can surface it as an internal error.
func (s *MCPServer) detailedTaskSnapshot(entry *taskEntry) (mcp.GetTaskResult, error) {
	s.tasksMu.RLock()
	taskCopy := entry.task
	storedResult := entry.result
	resultErr := entry.resultErr
	pendingInputRequests := maps.Clone(entry.inputRequests)
	s.tasksMu.RUnlock()

	result := mcp.NewGetTaskResult(taskCopy)
	result.SetResultType(mcp.ResultTypeComplete)

	switch taskCopy.Status {
	case mcp.TaskStatusCompleted:
		if storedResult != nil {
			raw, marshalErr := json.Marshal(storedResult)
			if marshalErr != nil {
				// The result cannot be encoded. Report it as a task error
				// rather than a successful but empty payload, which would
				// silently drop the tool output.
				return result, marshalErr
			}
			result.TaskResult = json.RawMessage(raw)
		}
	case mcp.TaskStatusFailed:
		if resultErr != nil {
			result.TaskError = taskErrorDetails(resultErr)
		}
	case mcp.TaskStatusInputRequired:
		// Copy the wire representation so hooks cannot mutate nested task parameters.
		raw, copyErr := json.Marshal(pendingInputRequests)
		if copyErr == nil {
			copyErr = json.Unmarshal(raw, &result.InputRequests)
		}
		if copyErr != nil {
			return result, fmt.Errorf("input requests cannot be copied: %w", copyErr)
		}
	}

	return result, nil
}

// taskNotificationParams renders a detailed task snapshot as the params of a
// notifications/tasks push: the DetailedTask fields without the resultType
// discriminator, which belongs to results, not notifications.
func taskNotificationParams(result mcp.GetTaskResult) (mcp.NotificationParams, error) {
	raw, err := json.Marshal(result)
	if err != nil {
		return mcp.NotificationParams{}, err
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return mcp.NotificationParams{}, err
	}
	delete(fields, "resultType")
	return mcp.NotificationParams{AdditionalFields: fields}, nil
}

func (s *MCPServer) taskNotification(entry *taskEntry) (mcp.JSONRPCNotification, error) {
	notification := mcp.JSONRPCNotification{
		JSONRPC:      mcp.JSONRPC_VERSION,
		Notification: mcp.Notification{Method: mcp.MethodNotificationTasks},
	}
	result, err := s.detailedTaskSnapshot(entry)
	if err != nil {
		return notification, err
	}
	notification.Params, err = taskNotificationParams(result)
	return notification, err
}

// maxMissedTaskStates bounds the store reads one subscriptions/listen causes.
const maxMissedTaskStates = 100

// notifyMissedTaskStates sends a new subscriber the state of each task that
// left working before the subscription began, which no later change reports.
func (s *MCPServer) notifyMissedTaskStates(ctx context.Context, session ClientSession, taskIDs []string) {
	if len(taskIDs) > maxMissedTaskStates {
		s.logTaskStore("task subscription: current state sent only for the first tasks",
			"requested", len(taskIDs), "limit", maxMissedTaskStates)
		taskIDs = taskIDs[:maxMissedTaskStates]
	}
	for _, id := range taskIDs {
		entry, err := s.getTaskEntry(ctx, id)
		if err != nil {
			if errors.Is(err, errTaskStoreFailure) {
				s.logTaskStore("task store: task not read for a new subscriber; its current state was not sent", "task", id, "error", err)
			}
			continue
		}
		s.tasksMu.RLock()
		working := entry.task.Status == mcp.TaskStatusWorking
		s.tasksMu.RUnlock()
		if working {
			continue
		}
		// A change made while sending may have been reported first, so send
		// again until the last state sent is the current one.
		var sent mcp.NotificationParams
		for {
			notification, err := s.taskNotification(entry)
			if err != nil || reflect.DeepEqual(notification.Params, sent) {
				break
			}
			if s.sendNotificationToSpecificClient(session, notification) != nil {
				break
			}
			sent = notification.Params
		}
	}
}

// notifyTaskSubscribers pushes a notifications/tasks notification carrying
// the complete DetailedTask to every session that subscribed to the task's ID
// via subscriptions/listen. Sessions without an active task subscription are
// skipped: modern task IDs are bearer handles, and an untargeted broadcast
// would leak them to sessions that never demonstrated knowledge of the ID.
//
// Delivery is best-effort: blocked notification channels drop the
// notification, and the client can always fall back to polling tasks/get.
func (s *MCPServer) notifyTaskSubscribers(entry *taskEntry) {
	notification, err := s.taskNotification(entry)
	if err != nil {
		// The detailed payload cannot be encoded; the poll path reports the
		// same failure to the client, so there is nothing sound to push.
		return
	}

	taskID := entry.task.TaskId

	deliver := func(session any) {
		filtered, ok := session.(SessionWithSubscriptionFilter)
		if !ok {
			return
		}
		filter, active := filtered.SubscriptionFilter()
		if !active {
			return
		}
		for _, subscribed := range filter.TaskIDs {
			if subscribed == taskID {
				// Error is dropped: a blocked channel must not stall task
				// execution, and the poll path remains available.
				_ = s.sendNotificationToSpecificClient(filtered, notification)
				return
			}
		}
	}

	s.sessions.Range(func(_, value any) bool {
		deliver(value)
		return true
	})
	s.listenSessions.Range(func(key, _ any) bool {
		deliver(key)
		return true
	})
}
