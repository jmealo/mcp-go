package client

import (
	"bytes"
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func TestClient_SubscribeToEventWaitsWhenHasMoreDoesNotAdvance(t *testing.T) {
	t.Run("same cursor", func(t *testing.T) { testHasMoreWithoutProgress(t, `"cursor":"1"`) })
	t.Run("null cursor", func(t *testing.T) { testHasMoreWithoutProgress(t, `"cursor":null`) })
}

// testHasMoreWithoutProgress subscribes to a server without mcp-go's own
// guard: every page claims that more wait and carries the given cursor.
func testHasMoreWithoutProgress(t *testing.T, cursor string) {
	t.Helper()
	var polls atomic.Int32
	srv := server.NewMCPServer("events", "1.0.0", server.WithEvents(server.EventsOptions{DefaultNextPoll: time.Millisecond}))
	srv.AddEvent(server.ServerEvent{
		Event: mcp.EventDescriptor{Name: "tick", Description: "Tick"},
		Check: func(context.Context, server.EventCheckRequest) (*server.EventResult, error) {
			polls.Add(1)
			return &server.EventResult{Cursor: ptr("1"), Events: []server.EventInput{{EventID: "same"}}}, nil
		},
	})
	inner := server.NewStreamableHTTPServer(srv)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		inner.ServeHTTP(recorder, r)
		maps.Copy(w.Header(), recorder.Header())
		w.Header().Del("Content-Length")
		w.WriteHeader(recorder.Code)
		page := bytes.ReplaceAll(recorder.Body.Bytes(), []byte(`"hasMore":false`), []byte(`"hasMore":true`))
		_, _ = w.Write(bytes.ReplaceAll(page, []byte(`"cursor":"1"`), []byte(cursor)))
	}))
	t.Cleanup(httpServer.Close)
	tr, err := transport.NewStreamableHTTP(httpServer.URL)
	require.NoError(t, err)
	c := NewClient(tr)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Start(t.Context()))
	_, err = c.Initialize(t.Context(), mcp.InitializeRequest{Params: mcp.InitializeParams{
		ClientInfo: mcp.Implementation{Name: "events-client", Version: "1.0.0"},
	}})
	require.NoError(t, err)

	const floor = 200 * time.Millisecond
	started := time.Now()
	sub, err := c.SubscribeToEvent(t.Context(), EventSubscriptionOptions{Name: "tick", Cursor: ptr("0"), PollFloor: floor})
	require.NoError(t, err)
	defer sub.Close()
	go func() {
		for range sub.Events() { // Delivery blocks until events are read.
		}
	}()
	time.Sleep(500 * time.Millisecond)
	made := int64(polls.Load())
	assert.GreaterOrEqual(t, made, int64(2))
	// One page may advance and be followed at once; the rest wait.
	assert.LessOrEqual(t, made, 2+int64(time.Since(started)/floor))
}
