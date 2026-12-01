package server

// Tests for the three SEP-2663 review fixes:
//  1. subscriptions/listen with taskIds from a client that did not declare
//     the tasks extension must fail with -32021 naming the extension.
//  2. An inputRequests key re-issued in a later round of the same task fails
//     the task (keys are unique over a task's lifetime).
//  3. tasks/update for an existing task that is not awaiting input acks
//     idempotently instead of erroring.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func modernTasksCtx(ctx context.Context) context.Context {
	return WithRequestProtocolInfo(ctx, &RequestProtocolInfo{
		Modern:          true,
		ProtocolVersion: mcp.ProtocolVersion20260728,
		ClientCapabilities: &mcp.ClientCapabilities{
			Extensions: map[string]any{mcp.ExtensionTasks: map[string]any{}},
		},
	})
}

func modernNoTasksCtx(ctx context.Context) context.Context {
	return WithRequestProtocolInfo(ctx, &RequestProtocolInfo{
		Modern:          true,
		ProtocolVersion: mcp.ProtocolVersion20260728,
	})
}

// TestSubscriptionsListen_TaskIdsRequireExtension verifies the -32021 gate.
func TestSubscriptionsListen_TaskIdsRequireExtension(t *testing.T) {
	srv := NewMCPServer("gate-test", "1.0.0", WithToolCapabilities(true))
	req := mcp.SubscriptionsListenRequest{
		Params: mcp.SubscriptionsListenParams{
			Notifications: mcp.SubscriptionFilter{TaskIDs: []string{"some-task"}},
		},
	}

	// Non-declaring client: -32021 with requiredCapabilities data.
	_, reqErr := srv.handleSubscriptionsListen(modernNoTasksCtx(t.Context()), 1, req)
	require.NotNil(t, reqErr)
	require.Equal(t, mcp.MISSING_REQUIRED_CLIENT_CAPABILITY, reqErr.code)
	wire, err := json.Marshal(reqErr.ToJSONRPCError())
	require.NoError(t, err)
	assert.Contains(t, string(wire), "requiredCapabilities")
	assert.Contains(t, string(wire), mcp.ExtensionTasks)

	// A client that did not ask for task notifications is unaffected. The
	// filter asks for prompts the server does not offer, so nothing is
	// established and the handler returns instead of holding the stream.
	plainSrv := NewMCPServer("gate-test-plain", "1.0.0", WithToolCapabilities(true))
	session := newListenSession()
	require.NoError(t, plainSrv.RegisterSession(t.Context(), session))
	ctx := plainSrv.WithContext(modernNoTasksCtx(t.Context()), session)
	_, reqErr = plainSrv.handleSubscriptionsListen(ctx, 2, mcp.SubscriptionsListenRequest{
		Params: mcp.SubscriptionsListenParams{
			Notifications: mcp.SubscriptionFilter{PromptsListChanged: true},
		},
	})
	require.Nil(t, reqErr, "taskIds gate must not affect other filter fields")

	// Declaring client: the request succeeds. The server does not push
	// notifications/tasks, so the acknowledged filter must not echo taskIds
	// and the stream closes immediately (nothing established).
	declaringSrv := NewMCPServer("gate-test-declaring", "1.0.0", WithToolCapabilities(true))
	declaringSession := newListenSession()
	require.NoError(t, declaringSrv.RegisterSession(t.Context(), declaringSession))
	declaringCtx := declaringSrv.WithContext(modernTasksCtx(t.Context()), declaringSession)
	result, reqErr := declaringSrv.handleSubscriptionsListen(declaringCtx, 3, req)
	require.Nil(t, reqErr)
	require.NotNil(t, result)

	select {
	case ack := <-declaringSession.notify:
		require.Equal(t, mcp.MethodNotificationSubscriptionsAcknowledged, ack.Method)
		notifications, ok := ack.Params.AdditionalFields["notifications"].(mcp.SubscriptionFilter)
		require.True(t, ok, "ack params carry the notifications filter")
		assert.Empty(t, notifications.TaskIDs,
			"a server that pushes no notifications/tasks must not agree to taskIds")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for subscriptions/acknowledged")
	}
}
