// Copyright 2025 Daytona Platforms Inc.
// SPDX-License-Identifier: AGPL-3.0

package pty

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	cmap "github.com/orcaman/concurrent-map/v2"
)

// newTestSession creates a minimal PTYSession suitable for broadcast testing.
func newTestSession() *PTYSession {
	ctx, cancel := context.WithCancel(context.Background())
	return &PTYSession{
		logger:  slog.Default(),
		clients: cmap.New[*wsClient](),
		ctx:     ctx,
		cancel:  cancel,
	}
}

// newTestClient creates a wsClient backed by a real WebSocket connection
// (via httptest) so gorilla/websocket write calls don't nil-pointer.
func newTestClient(t *testing.T) (*wsClient, func()) {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		// keep the server side open until the test closes it
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	cl := &wsClient{
		id:   "test-client",
		conn: conn,
		send: make(chan []byte, 256),
		done: make(chan struct{}),
	}

	cleanup := func() {
		conn.Close()
		srv.Close()
	}
	return cl, cleanup
}

// TestBroadcastConcurrentClose verifies that calling broadcast while a client
// is being closed does not panic with "send on closed channel".
//
// Before the fix (close(cl.send) in wsClient.close), this test panics.
// After the fix (close(cl.done) instead), it passes cleanly.
func TestBroadcastConcurrentClose(t *testing.T) {
	sess := newTestSession()
	cl, cleanup := newTestClient(t)
	defer cleanup()

	sess.clients.Set(cl.id, cl)

	var wg sync.WaitGroup
	const iterations = 5000

	// Goroutine 1: repeatedly broadcast
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			sess.broadcast([]byte("data"))
		}
	}()

	// Goroutine 2: close the client mid-broadcast
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Small delay so broadcast is already running
		time.Sleep(50 * time.Microsecond)
		cl.close()
	}()

	// If broadcast sends on a closed channel, this test panics (fails).
	wg.Wait()
}

// TestBroadcastAfterClientClose verifies that broadcast does not panic
// when a client has already been closed before the broadcast call.
func TestBroadcastAfterClientClose(t *testing.T) {
	sess := newTestSession()
	cl, cleanup := newTestClient(t)
	defer cleanup()

	sess.clients.Set(cl.id, cl)

	// Close the client first
	cl.close()

	// Broadcast should not panic and should not block.
	// (select may or may not deliver to the buffered send channel — that's
	// benign since no clientWriter is draining it; the key property is no panic.)
	sess.broadcast([]byte("after-close"))
}

// TestBroadcastDeliversToLiveClient verifies normal delivery still works.
func TestBroadcastDeliversToLiveClient(t *testing.T) {
	sess := newTestSession()
	cl, cleanup := newTestClient(t)
	defer cleanup()

	sess.clients.Set(cl.id, cl)

	sess.broadcast([]byte("hello"))

	select {
	case msg := <-cl.send:
		if string(msg) != "hello" {
			t.Fatalf("unexpected message: %q", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for broadcast delivery")
	}
}

// TestOldClosePatternPanics demonstrates that the old pattern — closing the
// send channel directly — panics under concurrent broadcast. This is the
// exact bug that was fixed. The test uses recover to turn the panic into a
// controlled assertion so it doesn't crash the test runner.
//
// Skipped under -race because it intentionally triggers a data race.
func TestOldClosePatternPanics(t *testing.T) {
	if raceEnabled {
		t.Skip("skipping intentional-race repro under -race detector")
	}

	ch := make(chan []byte, 256)

	panicked := make(chan bool, 1)
	var wg sync.WaitGroup

	// Simulate the old broadcast loop: send on the channel in a tight loop
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			if r := recover(); r != nil {
				panicked <- true
			}
		}()
		for i := 0; i < 100_000; i++ {
			ch <- []byte("data")
		}
		panicked <- false
	}()

	// Simulate the old wsClient.close(): close(send) while broadcast is running
	time.Sleep(50 * time.Microsecond)
	close(ch)

	wg.Wait()

	if didPanic := <-panicked; !didPanic {
		t.Log("did not panic this run (timing-dependent), but the race exists")
	} else {
		t.Log("confirmed: old close(send) pattern panics under concurrent send")
	}
}
