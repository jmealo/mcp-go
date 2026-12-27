package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/mcp"
)

func TestEventsAndTasks_ShareCapabilitiesAndListenFilter(t *testing.T) {
	srv := NewMCPServer("both", "1.0.0", WithTasksExtension(), WithEvents(EventsOptions{ListChanged: true}))

	extensions := srv.serverCapabilitiesSnapshot(true).Extensions
	assert.Contains(t, extensions, mcp.ExtensionTasks)
	assert.Contains(t, extensions, mcp.ExtensionEvents)

	want := mcp.SubscriptionFilter{TaskIDs: []string{"a"}, EventsListChanged: true}
	assert.Equal(t, want, srv.allowedSubscriptions(want))
	assert.False(t, mcp.SubscriptionFilter{TaskIDs: []string{"a"}}.IsEmpty())
	assert.False(t, mcp.SubscriptionFilter{EventsListChanged: true}.IsEmpty())
	assert.True(t, mcp.SubscriptionFilter{}.IsEmpty())
}

func TestEvents_HasMoreNeedsAnAdvancingCursor(t *testing.T) {
	srv := NewMCPServer("events", "1.0.0", WithEvents(EventsOptions{}))
	srv.AddEvent(ServerEvent{
		Event: mcp.EventDescriptor{Name: "tick", Description: "Tick"},
		Check: func(context.Context, EventCheckRequest) (*EventResult, error) {
			cursor := "1"
			return &EventResult{Cursor: &cursor, HasMore: true}, nil
		},
	})
	assert.True(t, poll(t, srv, map[string]any{"name": "tick", "cursor": "0"}).HasMore)
	stuck := poll(t, srv, map[string]any{"name": "tick", "cursor": "1"})
	assert.False(t, stuck.HasMore, "a client told to poll again at once would loop")
	assert.Positive(t, stuck.NextPollMs)
}

func TestEvents_LeaseStartedDuringACompatibleReplacementRunsTheNewCallbacks(t *testing.T) {
	var ran []string
	event := func(name string) ServerEvent {
		return ServerEvent{
			Event:         mcp.EventDescriptor{Name: "tick", Description: name},
			OnSubscribe:   func(context.Context, EventContext, map[string]any) error { ran = append(ran, name+" on"); return nil },
			OnUnsubscribe: func(context.Context, EventContext, map[string]any) { ran = append(ran, name+" off") },
		}
	}
	srv := NewMCPServer("events", "1.0.0", WithEvents(EventsOptions{}))
	srv.AddEvent(event("old"))
	stale, ok := srv.eventEntry("tick")
	require.True(t, ok)
	srv.AddEvent(event("new"))

	key, err := newEventLeaseKey("", false, "tick", nil)
	require.NoError(t, err)
	_, err = srv.acquireEventLease(t.Context(), stale, key, nil, srv.eventsOptions())
	require.NoError(t, err)
	srv.DeleteEvents("tick")
	assert.Equal(t, []string{"new on", "new off"}, ran)
}

func TestEvents_NextPollIsCappedAtHalfTheSubscriptionTTL(t *testing.T) {
	options := EventsOptions{PollSubscriptionTTL: time.Minute, DefaultNextPoll: 10 * time.Second}
	for _, tt := range []struct {
		name            string
		suggested, want time.Duration
	}{
		{"no suggestion uses the default", 0, 10 * time.Second},
		{"a short suggestion is kept", 5 * time.Second, 5 * time.Second},
		{"a long suggestion is capped", 5 * time.Minute, 30 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, nextPollInterval(tt.suggested, options))
		})
	}
	t.Run("a long default is capped", func(t *testing.T) {
		options := EventsOptions{PollSubscriptionTTL: 30 * time.Second}.withDefaults()
		require.Equal(t, 15*time.Second, nextPollInterval(0, options))
	})
}
