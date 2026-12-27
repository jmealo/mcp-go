package server

import (
	"testing"

	"github.com/stretchr/testify/assert"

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
