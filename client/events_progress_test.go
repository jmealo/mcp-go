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
	var polls atomic.Int32
	srv := server.NewMCPServer("events", "1.0.0", server.WithEvents(server.EventsOptions{DefaultNextPoll: time.Millisecond}))
	srv.AddEvent(server.ServerEvent{
		Event: mcp.EventDescriptor{Name: "tick", Description: "Tick"},
		Check: func(context.Context, server.EventCheckRequest) (*server.EventResult, error) {
			polls.Add(1)
			return &server.EventResult{Cursor: ptr("1"), Events: []server.EventInput{{EventID: "same"}}}, nil
		},
	})
	// A server without mcp-go's own guard: every page claims that more wait.
	inner := server.NewStreamableHTTPServer(srv)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		inner.ServeHTTP(recorder, r)
		maps.Copy(w.Header(), recorder.Header())
		w.Header().Del("Content-Length")
		w.WriteHeader(recorder.Code)
		_, _ = w.Write(bytes.ReplaceAll(recorder.Body.Bytes(), []byte(`"hasMore":false`), []byte(`"hasMore":true`)))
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

	sub, err := c.SubscribeToEvent(t.Context(), EventSubscriptionOptions{Name: "tick", Cursor: ptr("0"), PollFloor: 200 * time.Millisecond})
	require.NoError(t, err)
	defer sub.Close()
	go func() {
		for range sub.Events() { // Delivery blocks until events are read.
		}
	}()
	time.Sleep(500 * time.Millisecond)
	assert.GreaterOrEqual(t, polls.Load(), int32(2))
	assert.LessOrEqual(t, polls.Load(), int32(4), "one page that advances, then one poll per PollFloor")
}
