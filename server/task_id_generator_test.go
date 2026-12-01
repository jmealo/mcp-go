package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func taskIDServer(gen TaskIDGenerator) *MCPServer {
	srv := NewMCPServer("test", "1.0.0",
		WithTaskCapabilities(true, true, true),
		WithTasksExtension(),
		WithTaskIDGenerator(gen),
	)
	srv.AddTool(
		mcp.NewTool("slow", mcp.WithTaskSupport(mcp.TaskSupportOptional)),
		func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			<-ctx.Done()
			return mcp.NewToolResultText("done"), nil
		},
	)
	return srv
}

func createTask(t *testing.T, srv *MCPServer, args map[string]any) (*mcp.CreateTaskResult, *requestError) {
	t.Helper()
	ctx := buildModernContext(t.Context(), srv)
	result, reqErr := srv.handleToolCall(ctx, 1, mcp.CallToolRequest{Params: mcp.CallToolParams{Name: "slow", Arguments: args}})
	if reqErr != nil {
		return nil, reqErr
	}
	task, ok := result.(*mcp.CreateTaskResult)
	require.True(t, ok, "got %T", result)
	return task, nil
}

func TestTaskIDGenerator_UsesGeneratedID(t *testing.T) {
	var seen mcp.CallToolRequest
	srv := taskIDServer(func(_ context.Context, req mcp.CallToolRequest) string {
		seen = req
		return "slow-" + req.GetArguments()["n"].(string)
	})
	task, reqErr := createTask(t, srv, map[string]any{"n": "7"})
	require.Nil(t, reqErr)
	assert.Equal(t, "slow-7", task.Task.TaskId)
	assert.Equal(t, "slow", seen.Params.Name)

	ctx := buildModernContext(t.Context(), srv)
	got, reqErr := srv.handleGetTask(ctx, 2, mcp.GetTaskRequest{Params: mcp.GetTaskParams{TaskId: "slow-7"}})
	require.Nil(t, reqErr)
	assert.Equal(t, "slow-7", got.TaskId)
}

func TestTaskIDGenerator_EmptyFallsBackToUUID(t *testing.T) {
	srv := taskIDServer(func(context.Context, mcp.CallToolRequest) string { return "" })
	task, reqErr := createTask(t, srv, nil)
	require.Nil(t, reqErr)
	_, err := uuid.Parse(task.Task.TaskId)
	assert.NoError(t, err, "task ID %q", task.Task.TaskId)
}

func TestTaskIDGenerator_DuplicateIsRefusedAndKeepsTheFirstTask(t *testing.T) {
	srv := taskIDServer(func(context.Context, mcp.CallToolRequest) string { return "fixed" })
	_, reqErr := createTask(t, srv, nil)
	require.Nil(t, reqErr)
	srv.tasksMu.RLock()
	firstEntry := srv.tasks["fixed"]
	srv.tasksMu.RUnlock()

	_, reqErr = createTask(t, srv, nil)
	require.NotNil(t, reqErr, "a duplicate task ID was accepted")
	assert.Contains(t, reqErr.err.Error(), "already in use")

	srv.tasksMu.RLock()
	entry := srv.tasks["fixed"]
	active := srv.activeTasks
	srv.tasksMu.RUnlock()
	assert.Same(t, firstEntry, entry, "the refused task replaced the first one")
	assert.Equal(t, 1, active, "the refused task was counted")
	assert.Equal(t, "slow", entry.toolName)
}
