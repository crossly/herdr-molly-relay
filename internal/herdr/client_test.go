package herdr

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// shortTempDir creates a short temporary directory under /tmp so Unix domain socket
// paths always stay well below macOS's 104-byte sockaddr_un.sun_path limit.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "herdr-t-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type mockRequest struct {
	ID     string          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type mockUnixServer struct {
	sockPath string
	ln       net.Listener
	wg       sync.WaitGroup
	handler  func(conn net.Conn, req mockRequest)
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   bool
}

func startMockUnixServer(t *testing.T, sockPath string, handler func(conn net.Conn, req mockRequest)) *mockUnixServer {
	t.Helper()
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sockPath, err)
	}
	srv := &mockUnixServer{
		sockPath: sockPath,
		ln:       ln,
		handler:  handler,
		conns:    make(map[net.Conn]struct{}),
	}
	srv.wg.Add(1)
	go srv.acceptLoop()
	t.Cleanup(srv.Close)
	return srv
}

func (s *mockUnixServer) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
			}()
			sc := bufio.NewScanner(c)
			sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
			if !sc.Scan() {
				return
			}
			var req mockRequest
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				_, _ = fmt.Fprintf(c, `{"id":"","error":{"code":"invalid_request","message":"bad json"}}`+"\n")
				return
			}
			s.handler(c, req)
		}(conn)
	}
}

func (s *mockUnixServer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	_ = s.ln.Close()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	_ = os.Remove(s.sockPath)
}

func TestPing(t *testing.T) {
	t.Run("protocol22_pong", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")
		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
			if req.Method != "ping" {
				t.Errorf("expected method ping, got %q", req.Method)
			}
			_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"type":"pong","version":"0.9.5","protocol":22}}`+"\n", req.ID)
		})

		c := NewClient(sock, "/usr/bin/true")
		if c.SocketPath() != sock {
			t.Fatalf("SocketPath mismatch: got %q want %q", c.SocketPath(), sock)
		}
		if c.HerdrBin() != "/usr/bin/true" {
			t.Fatalf("HerdrBin mismatch: got %q", c.HerdrBin())
		}

		info, err := c.Ping(context.Background())
		if err != nil {
			t.Fatalf("Ping failed: %v", err)
		}
		if info.Version != "0.9.5" || info.Protocol != 22 {
			t.Fatalf("unexpected PingInfo: %+v", info)
		}
	})

	t.Run("alternate_field_names_and_ok_flag", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")
		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
			_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":true,"result":{"server_version":"0.9.6","protocol_version":23}}`+"\n", req.ID)
		})

		c := NewClient(sock, "")
		info, err := c.Ping(context.Background())
		if err != nil {
			t.Fatalf("Ping failed: %v", err)
		}
		if info.Version != "0.9.6" || info.Protocol != 23 {
			t.Fatalf("unexpected PingInfo: %+v", info)
		}
	})
}

func TestCallSuccessAndParamsNormalization(t *testing.T) {
	sock := filepath.Join(shortTempDir(t), "herdr.sock")

	var gotMethod string
	var gotParams string
	startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		gotMethod = req.Method
		gotParams = string(req.Params)
		_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":true,"result":{"workspaces":[{"id":"w1"}]}}`+"\n", req.ID)
	})

	c := NewClient(sock, "")

	// Nil params should normalize to {}.
	res, err := c.Call(context.Background(), "workspace.list", nil, "")
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if gotMethod != "workspace.list" || gotParams != "{}" {
		t.Fatalf("unexpected request method=%q params=%q", gotMethod, gotParams)
	}
	if !strings.Contains(string(res), `"w1"`) {
		t.Fatalf("unexpected result: %s", string(res))
	}

	// Multiline pretty-printed params should be compacted into single-line JSON.
	pretty := json.RawMessage("{\n  \"pane_id\": \"p-42\",\n  \"lines\": 50\n}")
	if _, err := c.Call(context.Background(), "pane.read", pretty, "default"); err != nil {
		t.Fatalf("Call with multiline params failed: %v", err)
	}
	if strings.Contains(gotParams, "\n") {
		t.Fatalf("expected compacted single-line params, got %q", gotParams)
	}
	if gotParams != `{"pane_id":"p-42","lines":50}` {
		t.Fatalf("unexpected compacted params: %s", gotParams)
	}
}

func TestCallRpcErrors(t *testing.T) {
	t.Run("structured_error_preserves_code", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")
		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
			_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":false,"error":{"code":"method_unsupported","message":"method foo.bar is not supported"}}`+"\n", req.ID)
		})

		c := NewClient(sock, "")
		_, err := c.Call(context.Background(), "foo.bar", nil, "")
		if err == nil {
			t.Fatal("expected RpcError, got nil")
		}
		var rpcErr *RpcError
		if !errors.As(err, &rpcErr) {
			t.Fatalf("expected *RpcError, got %T (%v)", err, err)
		}
		if rpcErr.Code != "method_unsupported" {
			t.Fatalf("expected code method_unsupported, got %q", rpcErr.Code)
		}
		if rpcErr.Message != "method foo.bar is not supported" {
			t.Fatalf("unexpected message: %q", rpcErr.Message)
		}
	})

	t.Run("string_error_format", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")
		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
			_, _ = fmt.Fprintf(conn, `{"id":%q,"error":"permission denied"}`+"\n", req.ID)
		})

		c := NewClient(sock, "")
		_, err := c.Call(context.Background(), "pane.close", nil, "")
		var rpcErr *RpcError
		if !errors.As(err, &rpcErr) {
			t.Fatalf("expected *RpcError, got %T (%v)", err, err)
		}
		if rpcErr.Message != "permission denied" {
			t.Fatalf("unexpected message: %q", rpcErr.Message)
		}
	})
}

func TestCallLargeResponseOver100KB(t *testing.T) {
	sock := filepath.Join(shortTempDir(t), "herdr.sock")
	bigText := strings.Repeat("A", 256*1024) // 256 KiB (> default 64 KiB scanner limit)

	startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		payload, _ := json.Marshal(map[string]any{
			"id": req.ID,
			"result": map[string]any{
				"pane_id": "p-big",
				"text":    bigText,
			},
		})
		payload = append(payload, '\n')
		_, _ = conn.Write(payload)
	})

	c := NewClient(sock, "")
	raw, err := c.Call(context.Background(), "pane.read", json.RawMessage(`{"pane_id":"p-big"}`), "")
	if err != nil {
		t.Fatalf("Call large response failed: %v", err)
	}
	var parsed struct {
		PaneID string `json:"pane_id"`
		Text   string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal large response: %v", err)
	}
	if parsed.PaneID != "p-big" || len(parsed.Text) != len(bigText) {
		t.Fatalf("unexpected large response: pane=%q len=%d want=%d", parsed.PaneID, len(parsed.Text), len(bigText))
	}
}

func TestCallNamedSessionAndTraversalGuard(t *testing.T) {
	dir := shortTempDir(t)
	defaultSock := filepath.Join(dir, "herdr.sock")
	workSock := filepath.Join(dir, "work.sock")

	startMockUnixServer(t, defaultSock, func(conn net.Conn, req mockRequest) {
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"session":"default"}}`+"\n", req.ID)
	})
	startMockUnixServer(t, workSock, func(conn net.Conn, req mockRequest) {
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"session":"work"}}`+"\n", req.ID)
	})

	c := NewClient(defaultSock, "")

	res, err := c.Call(context.Background(), "session.snapshot", nil, "work")
	if err != nil {
		t.Fatalf("Call(session=work) failed: %v", err)
	}
	if !strings.Contains(string(res), `"work"`) {
		t.Fatalf("expected work session response, got %s", string(res))
	}

	// Reject path traversal in session name.
	_, err = c.Call(context.Background(), "ping", nil, "../etc/passwd")
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Code != "invalid_session" {
		t.Fatalf("expected invalid_session RpcError, got %v", err)
	}
}

func TestListSessions(t *testing.T) {
	dir := shortTempDir(t)
	defaultSock := filepath.Join(dir, "herdr.sock")
	workSock := filepath.Join(dir, "work.sock")
	deadSock := filepath.Join(dir, "stale.sock")
	clientSock := filepath.Join(dir, "herdr-client.sock")

	startMockUnixServer(t, defaultSock, func(conn net.Conn, req mockRequest) {
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{}}`+"\n", req.ID)
	})
	startMockUnixServer(t, workSock, func(conn net.Conn, req mockRequest) {
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{}}`+"\n", req.ID)
	})
	// Create stale (non-listening) socket file and a client UI socket file that must be ignored.
	if err := os.WriteFile(deadSock, nil, 0o600); err != nil {
		t.Fatalf("create stale socket file: %v", err)
	}
	if err := os.WriteFile(clientSock, nil, 0o600); err != nil {
		t.Fatalf("create client socket file: %v", err)
	}

	c := NewClient(defaultSock, "")
	sessions, err := c.ListSessions(context.Background())
	if err != nil {
		t.Fatalf("ListSessions failed: %v", err)
	}

	byName := make(map[string]SessionInfo, len(sessions))
	for _, s := range sessions {
		byName[s.Name] = s
	}

	if _, bad := byName["herdr-client"]; bad {
		t.Fatalf("herdr-client.sock should be excluded from sessions: %+v", sessions)
	}
	if len(sessions) != 3 {
		t.Fatalf("expected 3 sessions (default, stale, work), got %d: %+v", len(sessions), sessions)
	}
	if sessions[0].Name != "default" || !sessions[0].Active {
		t.Fatalf("expected default active first, got %+v", sessions[0])
	}
	if !byName["work"].Active {
		t.Fatalf("expected work session active, got %+v", byName["work"])
	}
	if byName["stale"].Active {
		t.Fatalf("expected stale session inactive, got %+v", byName["stale"])
	}
}

func TestEnsureServer(t *testing.T) {
	t.Run("already_running", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")
		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {})

		c := NewClient(sock, "/nonexistent/herdr")
		if err := c.EnsureServer(context.Background()); err != nil {
			t.Fatalf("EnsureServer should succeed when socket already listening: %v", err)
		}
	})

	t.Run("starts_detached_when_missing", func(t *testing.T) {
		dir := shortTempDir(t)
		sock := filepath.Join(dir, "herdr.sock")
		fakeBin := filepath.Join(dir, "fake-herdr")

		// Fake herdr binary that listens on sock for 2s when invoked with "server".
		script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "server" ]; then
  exec python3 -c '
import socket, time, os
p = %q
try: os.unlink(p)
except FileNotFoundError: pass
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.bind(p)
s.listen(5)
s.settimeout(2.0)
end = time.time() + 2.0
while time.time() < end:
    try:
        c, _ = s.accept()
        c.close()
    except socket.timeout:
        break
s.close()
'
fi
exit 1
`, sock)
		if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
			t.Fatalf("write fake herdr: %v", err)
		}

		c := NewClient(sock, fakeBin)
		c.ensureTimeout = 3 * time.Second
		c.ensurePollInterval = 50 * time.Millisecond

		if err := c.EnsureServer(context.Background()); err != nil {
			t.Fatalf("EnsureServer failed to start fake server: %v", err)
		}
	})
}

func TestStartEventLoopProtocol22AndReconnect(t *testing.T) {
	dir := shortTempDir(t)
	sock := filepath.Join(dir, "herdr.sock")

	type receivedEvent struct {
		kind    string
		payload string
	}
	eventsCh := make(chan receivedEvent, 16)

	var connCount atomic.Int32
	dropFirst := make(chan struct{})

	// First server instance: accepts Protocol 22 typed subscriptions, sends subscription_started + 1 event, then closes.
	srv1 := startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		connCount.Add(1)
		if req.Method != "events.subscribe" {
			t.Errorf("expected events.subscribe, got %q", req.Method)
			return
		}
		// Verify subscriptions array contains Protocol 22 {"type":"..."} objects.
		var p struct {
			Subscriptions []struct {
				Type string `json:"type"`
			} `json:"subscriptions"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil || len(p.Subscriptions) == 0 || p.Subscriptions[0].Type == "" {
			t.Errorf("expected protocol 22 typed subscriptions, got %s", string(req.Params))
			return
		}
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"type":"subscription_started"}}`+"\n", req.ID)
		_, _ = fmt.Fprintf(conn, `{"event":"pane_updated","data":{"type":"pane_updated","pane_id":"p1"}}`+"\n")
		<-dropFirst
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := NewClient(sock, "")
	c.eventBackoffMin = 50 * time.Millisecond
	c.eventBackoffMax = 200 * time.Millisecond
	c.StartEventLoop(ctx, func(kind string, payload json.RawMessage) {
		eventsCh <- receivedEvent{kind: kind, payload: string(payload)}
	})

	// Expect first event (subscription_started ack must NOT be delivered).
	select {
	case ev := <-eventsCh:
		if ev.kind != "pane_updated" || !strings.Contains(ev.payload, `"p1"`) {
			t.Fatalf("unexpected first event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first event")
	}

	// Simulate daemon restart: close srv1, brief gap, start srv2 on the same socket path.
	close(dropFirst)
	srv1.Close()

	time.Sleep(120 * time.Millisecond)

	srv2 := startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		connCount.Add(1)
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"type":"subscription_started"}}`+"\n", req.ID)
		_, _ = fmt.Fprintf(conn, `{"event":"workspace_focused","data":{"type":"workspace_focused","workspace_id":"w2"}}`+"\n")
		// Hold connection open until client cancels ctx.
		buf := make([]byte, 16)
		_, _ = conn.Read(buf)
	})
	defer srv2.Close()

	select {
	case ev := <-eventsCh:
		if ev.kind != "workspace_focused" || !strings.Contains(ev.payload, `"w2"`) {
			t.Fatalf("unexpected post-reconnect event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for event after reconnect")
	}

	if connCount.Load() < 2 {
		t.Fatalf("expected at least 2 connections across restart, got %d", connCount.Load())
	}

	cancel()
}

func TestStartEventLoopLegacyStringFallback(t *testing.T) {
	sock := filepath.Join(shortTempDir(t), "herdr.sock")

	type receivedEvent struct {
		kind    string
		payload string
	}
	eventsCh := make(chan receivedEvent, 4)

	startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		var strSubs struct {
			Subscriptions []string `json:"subscriptions"`
		}
		if err := json.Unmarshal(req.Params, &strSubs); err != nil || len(strSubs.Subscriptions) == 0 {
			// Reject non-string subscriptions like a legacy mock server would.
			_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":false,"error":{"code":"invalid_request","message":"expected string array"}}`+"\n", req.ID)
			return
		}
		_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":true,"result":{"type":"subscription_started"}}`+"\n", req.ID)
		_, _ = fmt.Fprintf(conn, `{"event":"agent.status","payload":{"pane_id":"p9","status":"working"}}`+"\n")
		buf := make([]byte, 16)
		_, _ = conn.Read(buf)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := NewClient(sock, "")
	c.eventBackoffMin = 50 * time.Millisecond
	c.eventBackoffMax = 200 * time.Millisecond
	c.StartEventLoop(ctx, func(kind string, payload json.RawMessage) {
		eventsCh <- receivedEvent{kind: kind, payload: string(payload)}
	})

	select {
	case ev := <-eventsCh:
		if ev.kind != "agent.status" || !strings.Contains(ev.payload, `"working"`) {
			t.Fatalf("unexpected fallback event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for fallback legacy subscription event")
	}
}

func TestCallContextCancellation(t *testing.T) {
	sock := filepath.Join(shortTempDir(t), "herdr.sock")
	release := make(chan struct{})
	defer close(release)

	startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		<-release
	})

	c := NewClient(sock, "")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := c.Call(ctx, "pane.read", nil, "")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if time.Since(start) > 1*time.Second {
		t.Fatalf("cancellation took too long: %v", time.Since(start))
	}
}

func TestRpcErrorAccessors(t *testing.T) {
	err := &RpcError{Code: "method_unsupported", Message: "not supported"}
	if got := err.ErrorCode(); got != "method_unsupported" {
		t.Fatalf("ErrorCode() = %q, want method_unsupported", got)
	}
	if got := err.ErrorMessage(); got != "not supported" {
		t.Fatalf("ErrorMessage() = %q, want not supported", got)
	}

	var nilErr *RpcError
	if got := nilErr.ErrorCode(); got != "" {
		t.Fatalf("nil.ErrorCode() = %q, want empty", got)
	}
	if got := nilErr.ErrorMessage(); got != "" {
		t.Fatalf("nil.ErrorMessage() = %q, want empty", got)
	}
}

func TestStartEventLoopAllFourSerdeShapesAndUnstrippedPayload(t *testing.T) {
	sock := filepath.Join(shortTempDir(t), "herdr.sock")

	type receivedEvent struct {
		kind    string
		payload string
	}
	eventsCh := make(chan receivedEvent, 16)

	expectedFrames := []struct {
		raw      string
		wantKind string
	}{
		{
			raw:      `{"event":"pane_scroll_changed","data":{"pane_id":"w1:p1","offset":42}}`,
			wantKind: "pane_scroll_changed",
		},
		{
			raw:      `{"type":"pane_output_matched","pane_id":"w1:p1","match":"DONE"}`,
			wantKind: "pane_output_matched",
		},
		{
			raw:      `{"event":{"type":"pane_scroll_changed","data":{"pane_id":"w1:p1","offset":99}}}`,
			wantKind: "pane_scroll_changed",
		},
		{
			raw:      `{"pane_scroll_changed":{"pane_id":"w1:p1","offset":7}}`,
			wantKind: "pane_scroll_changed",
		},
		{
			raw:      `{"event":"pane.closed","data":{"pane_id":"w1:p2"}}`,
			wantKind: "pane.closed",
		},
	}

	startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
		// Send control acks that MUST be skipped.
		_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"type":"subscription_started"}}`+"\n", req.ID)
		_, _ = fmt.Fprintf(conn, `{"type":"subscription_started"}`+"\n")
		_, _ = fmt.Fprintf(conn, `{"type":"pong","version":"0.9.5"}`+"\n")
		_, _ = fmt.Fprintf(conn, `{"event":"pong"}`+"\n")
		_, _ = fmt.Fprintf(conn, `{"event":{"type":"pong"}}`+"\n")
		_, _ = fmt.Fprintf(conn, `{"result":{"type":"pong"}}`+"\n")

		// Send all 4 serde shapes + pane.closed.
		for _, f := range expectedFrames {
			_, _ = fmt.Fprintf(conn, "%s\n", f.raw)
		}

		buf := make([]byte, 16)
		_, _ = conn.Read(buf)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := NewClient(sock, "")
	c.eventBackoffMin = 25 * time.Millisecond
	c.eventBackoffMax = 100 * time.Millisecond
	c.StartEventLoop(ctx, func(kind string, payload json.RawMessage) {
		eventsCh <- receivedEvent{kind: kind, payload: string(payload)}
	})

	for i, want := range expectedFrames {
		select {
		case got := <-eventsCh:
			if got.kind != want.wantKind {
				t.Fatalf("frame %d: eventKind = %q, want %q (payload=%s)", i, got.kind, want.wantKind, got.payload)
			}
			if got.payload != want.raw {
				t.Fatalf("frame %d: payload was modified/stripped!\ngot:  %s\nwant: %s", i, got.payload, want.raw)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for frame %d (%s)", i, want.wantKind)
		}
	}

	// Ensure no stray control ack frames were delivered.
	select {
	case extra := <-eventsCh:
		t.Fatalf("unexpected extra event delivered: %+v", extra)
	case <-time.After(80 * time.Millisecond):
	}
}

func TestStartEventLoopLegacyFallbackNotPermanent(t *testing.T) {
	t.Run("transient_eof_and_non_schema_error_do_not_switch_to_legacy", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")

		var attempt atomic.Int32
		var sawLegacy atomic.Bool
		eventsCh := make(chan string, 4)

		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
			var strSubs struct {
				Subscriptions []string `json:"subscriptions"`
			}
			if json.Unmarshal(req.Params, &strSubs) == nil && len(strSubs.Subscriptions) > 0 {
				sawLegacy.Store(true)
			}

			n := attempt.Add(1)
			switch n {
			case 1:
				// Transient EOF before ack.
				return
			case 2:
				// Transient non-schema RPC error before ack.
				_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":false,"error":{"code":"internal_error","message":"daemon busy, retry"}}`+"\n", req.ID)
				return
			default:
				_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"type":"subscription_started"}}`+"\n", req.ID)
				_, _ = fmt.Fprintf(conn, `{"type":"pane_updated","pane_id":"p22"}`+"\n")
				buf := make([]byte, 16)
				_, _ = conn.Read(buf)
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		c := NewClient(sock, "")
		c.eventBackoffMin = 20 * time.Millisecond
		c.eventBackoffMax = 50 * time.Millisecond
		c.StartEventLoop(ctx, func(kind string, payload json.RawMessage) {
			eventsCh <- kind
		})

		select {
		case kind := <-eventsCh:
			if kind != "pane_updated" {
				t.Fatalf("got kind %q, want pane_updated", kind)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for event after transient failures")
		}

		if sawLegacy.Load() {
			t.Fatal("client switched to legacy string subscriptions on transient EOF/internal_error")
		}
	})

	t.Run("resets_to_protocol22_after_legacy_session_disconnect", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "herdr.sock")

		var phase atomic.Int32 // 0 = legacy-only server, 1 = upgraded protocol 22 server
		var p22AfterUpgrade atomic.Bool
		eventsCh := make(chan string, 8)
		dropLegacy := make(chan struct{})

		startMockUnixServer(t, sock, func(conn net.Conn, req mockRequest) {
			var typedSubs struct {
				Subscriptions []struct {
					Type string `json:"type"`
				} `json:"subscriptions"`
			}
			isTyped := json.Unmarshal(req.Params, &typedSubs) == nil && len(typedSubs.Subscriptions) > 0 && typedSubs.Subscriptions[0].Type != ""

			if phase.Load() == 0 {
				if isTyped {
					_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":false,"error":{"code":"invalid_params","message":"expected string array"}}`+"\n", req.ID)
					return
				}
				_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":true,"result":{"type":"subscription_started"}}`+"\n", req.ID)
				_, _ = fmt.Fprintf(conn, `{"event":"legacy.event","data":{"v":1}}`+"\n")
				<-dropLegacy
				return
			}

			// Phase 1: daemon upgraded to Protocol 22 (only accepts typed subscriptions).
			if !isTyped {
				_, _ = fmt.Fprintf(conn, `{"id":%q,"ok":false,"error":{"code":"invalid_params","message":"expected typed subscription objects"}}`+"\n", req.ID)
				return
			}
			p22AfterUpgrade.Store(true)
			_, _ = fmt.Fprintf(conn, `{"id":%q,"result":{"type":"subscription_started"}}`+"\n", req.ID)
			_, _ = fmt.Fprintf(conn, `{"event":"p22.event","data":{"v":2}}`+"\n")
			buf := make([]byte, 16)
			_, _ = conn.Read(buf)
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		c := NewClient(sock, "")
		c.eventBackoffMin = 20 * time.Millisecond
		c.eventBackoffMax = 50 * time.Millisecond
		c.StartEventLoop(ctx, func(kind string, payload json.RawMessage) {
			eventsCh <- kind
		})

		select {
		case kind := <-eventsCh:
			if kind != "legacy.event" {
				t.Fatalf("expected legacy.event, got %q", kind)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for legacy.event")
		}

		// Upgrade daemon to Protocol 22 and drop legacy connection.
		phase.Store(1)
		close(dropLegacy)

		select {
		case kind := <-eventsCh:
			if kind != "p22.event" {
				t.Fatalf("expected p22.event after upgrade, got %q", kind)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for p22.event after reconnect")
		}

		if !p22AfterUpgrade.Load() {
			t.Fatal("expected client to reconnect using Protocol 22 typed subscriptions after legacy disconnect")
		}
	})
}
