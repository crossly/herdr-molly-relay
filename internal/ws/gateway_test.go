package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/mollystudio/herdr-molly-relay/internal/config"
	"github.com/mollystudio/herdr-molly-relay/internal/protocol"
)

type fakeHerdr struct {
	pingInfo  HerdrPingInfo
	callCount atomic.Int32
	lastCall  struct {
		mu      sync.Mutex
		method  string
		params  string
		session string
	}
}

func (f *fakeHerdr) Ping(_ context.Context) (HerdrPingInfo, error) {
	return f.pingInfo, nil
}

func (f *fakeHerdr) Call(_ context.Context, method string, params json.RawMessage, session string) (json.RawMessage, error) {
	n := f.callCount.Add(1)
	f.lastCall.mu.Lock()
	f.lastCall.method = method
	f.lastCall.params = string(params)
	f.lastCall.session = session
	f.lastCall.mu.Unlock()
	b, _ := json.Marshal(map[string]any{
		"echo_method": method,
		"session":     session,
		"call_num":    n,
	})
	return b, nil
}

func (f *fakeHerdr) ListSessions(_ context.Context) (any, error) {
	return []map[string]any{
		{"name": "default", "active": true},
	}, nil
}

type fakeHost struct {
	home string
}

func (f *fakeHost) HomeDir() string                                     { return f.home }
func (f *fakeHost) Stat(p string) (any, error)                          { return map[string]any{"path": p, "exists": true}, nil }
func (f *fakeHost) ListDir(p string) (any, error)                       { return map[string]any{"path": p, "entries": []string{"a.txt"}}, nil }
func (f *fakeHost) ReadChunk(p string, off int64, max int, align bool) (any, error) {
	return map[string]any{"path": p, "offset": off, "max": max, "align": align}, nil
}
func (f *fakeHost) ReadBinary(p string, max int) (any, error) {
	return map[string]any{"path": p, "max": max, "b64": "AQID"}, nil
}
func (f *fakeHost) Mkdir(p string) (any, error) { return map[string]any{"path": p, "created": true}, nil }
func (f *fakeHost) ListWorkspaceFiles(_ context.Context, cwd string, max int) (any, error) {
	return map[string]any{"cwd": cwd, "max": max, "files": []string{"README.md"}}, nil
}
func (f *fakeHost) ReadWorkspaceFile(cwd, rel string) (any, error) {
	return map[string]any{"cwd": cwd, "rel": rel, "content": "hello"}, nil
}
func (f *fakeHost) GitStatus(_ context.Context, cwd string) (any, error) {
	return map[string]any{"cwd": cwd, "branch": "main"}, nil
}
func (f *fakeHost) GitDiff(_ context.Context, cwd, fp string) (any, error) {
	return map[string]any{"cwd": cwd, "file_path": fp, "diff": "+line"}, nil
}
func (f *fakeHost) IndexProjects(_ context.Context, roots []string, maxDepth int) (any, error) {
	return map[string]any{"roots": roots, "max_depth": maxDepth}, nil
}
func (f *fakeHost) ProbeWorkspaceIcons(cwds []string) (any, error) {
	return map[string]any{"cwds": cwds}, nil
}
func (f *fakeHost) SqliteQuery(_ context.Context, dbPath, sql string) (any, error) {
	return map[string]any{"db_path": dbPath, "sql": sql, "rows": []any{}}, nil
}
func (f *fakeHost) ExecReadOnlyAllowlisted(_ context.Context, cmd string, timeoutMs int) (any, error) {
	return map[string]any{"cmd": cmd, "timeout_ms": timeoutMs, "stdout": "ok"}, nil
}

type fakeWatcher struct {
	mu      sync.Mutex
	watched map[string]string
}

func newFakeWatcher() *fakeWatcher {
	return &fakeWatcher{watched: make(map[string]string)}
}

func (w *fakeWatcher) Watch(paneID, absPath string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.watched[paneID] = absPath
	return nil
}

func (w *fakeWatcher) Unwatch(paneID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.watched, paneID)
}

type fakePty struct {
	mu          sync.Mutex
	openCalls   int
	closedSIDs  []string
	closeAllCnt int
	inputs      []string
	keys        [][]string
	resizes     [][2]int
	scrolls     []string
	onFrames    map[string]func(protocol.Envelope)
}

func newFakePty() *fakePty {
	return &fakePty{onFrames: make(map[string]func(protocol.Envelope))}
}

func (p *fakePty) Open(_ context.Context, sid, paneID string, cols, rows int, takeover bool, onFrame func(protocol.Envelope)) error {
	p.mu.Lock()
	p.openCalls++
	p.onFrames[sid] = onFrame
	p.mu.Unlock()
	if onFrame != nil {
		onFrame(protocol.Envelope{
			T:      "pty.status",
			SID:    sid,
			PaneID: paneID,
			Live:   protocol.BoolPtr(true),
			Reason: "connected",
		})
	}
	return nil
}

func (p *fakePty) SendInput(sid, data string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inputs = append(p.inputs, sid+":"+data)
	return nil
}

func (p *fakePty) SendKeys(sid string, keys []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys = append(p.keys, append([]string{sid}, keys...))
	return nil
}

func (p *fakePty) Resize(_ string, cols, rows int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resizes = append(p.resizes, [2]int{cols, rows})
	return nil
}

func (p *fakePty) Scroll(sid, dir string, lines int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.scrolls = append(p.scrolls, sid+":"+dir)
	return nil
}

func (p *fakePty) Close(sid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closedSIDs = append(p.closedSIDs, sid)
	delete(p.onFrames, sid)
}

func (p *fakePty) CloseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closeAllCnt++
}

type fakeBlob struct {
	uploads atomic.Int32
	reads   atomic.Int32
}

func (b *fakeBlob) HandleUpload(w http.ResponseWriter, r *http.Request) {
	b.uploads.Add(1)
	_, _ = io.ReadAll(r.Body)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "remote_path": "/tmp/uploaded.bin"})
}

func (b *fakeBlob) HandleRead(w http.ResponseWriter, _ *http.Request) {
	b.reads.Add(1)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("blob-bytes"))
}

func newTestGateway(t *testing.T, allowQuery bool, ringCap int) (*Gateway, *httptest.Server, *fakeHerdr, *fakeWatcher, *fakePty, *fakeBlob) {
	t.Helper()
	herdr := &fakeHerdr{pingInfo: HerdrPingInfo{Version: "0.9.5", Protocol: 2}}
	host := &fakeHost{home: "/Users/test"}
	watcher := newFakeWatcher()
	pty := newFakePty()
	blob := &fakeBlob{}
	gw := NewGateway(GatewayConfig{
		Token:             "secret-test-token-123",
		AllowQueryToken:   allowQuery,
		Herdr:             herdr,
		Host:              host,
		Watcher:           watcher,
		Pty:               pty,
		Blob:              blob,
		EventRingCapacity: ringCap,
		HeartbeatInterval: 2 * time.Second,
		HeartbeatTimeout:  1 * time.Second,
	})
	srv := httptest.NewServer(gw.Handler())
	t.Cleanup(func() {
		gw.CloseAll()
		srv.Close()
	})
	return gw, srv, herdr, watcher, pty, blob
}

func dialWS(t *testing.T, rawURL string, token string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opts := &websocket.DialOptions{}
	if token != "" {
		opts.HTTPHeader = http.Header{
			"Authorization": []string{"Bearer " + token},
		}
	}
	conn, _, err := websocket.Dial(ctx, rawURL, opts)
	if err != nil {
		t.Fatalf("dial ws %s: %v", rawURL, err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func sendEnv(t *testing.T, conn *websocket.Conn, env protocol.Envelope) {
	t.Helper()
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal env: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatalf("write ws: %v", err)
	}
}

func readEnv(t *testing.T, conn *websocket.Conn) protocol.Envelope {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read ws: %v", err)
	}
	var env protocol.Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal env: %v", err)
	}
	return env
}

func TestHealthAndAuthMiddleware(t *testing.T) {
	_, srv, _, _, _, blob := newTestGateway(t, false, 64)

	// Unauthenticated /health
	res, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", res.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	if body["ok"] != true || body["service"] != "herdr-molly-relay" {
		t.Fatalf("unexpected unauth health body: %#v", body)
	}
	if _, leaked := body["home"]; leaked {
		t.Fatalf("unauthenticated /health must not expose home: %#v", body)
	}

	// Authenticated /health
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/health", nil)
	req.Header.Set("Authorization", "Bearer secret-test-token-123")
	res2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("auth GET /health: %v", err)
	}
	defer res2.Body.Close()
	var authBody map[string]any
	if err := json.NewDecoder(res2.Body).Decode(&authBody); err != nil {
		t.Fatalf("decode auth /health: %v", err)
	}
	if authBody["authenticated"] != true ||
		authBody["relay_version"] != protocol.RelayVersion ||
		authBody["herdr_version"] != "0.9.5" ||
		authBody["os"] != runtime.GOOS ||
		authBody["home"] != "/Users/test" {
		t.Fatalf("unexpected auth health body: %#v", authBody)
	}

	// Unauthorized WS & query token disabled
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, wsURL+"?token=secret-test-token-123", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 when query token disabled, got err=%v resp=%v", err, resp)
	}

	// Blob endpoints require auth
	upRes, err := http.Post(srv.URL+"/v1/blobs/upload", "application/octet-stream", strings.NewReader("abc"))
	if err != nil {
		t.Fatalf("unauth upload: %v", err)
	}
	upRes.Body.Close()
	if upRes.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauth blob upload, got %d", upRes.StatusCode)
	}

	// Authorized blob upload + read
	upReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/blobs/upload", strings.NewReader("abc"))
	upReq.Header.Set("Authorization", "Bearer secret-test-token-123")
	upOK, err := http.DefaultClient.Do(upReq)
	if err != nil {
		t.Fatalf("auth upload: %v", err)
	}
	upOK.Body.Close()
	if upOK.StatusCode != http.StatusOK || blob.uploads.Load() != 1 {
		t.Fatalf("expected 200 and 1 upload, got status=%d uploads=%d", upOK.StatusCode, blob.uploads.Load())
	}

	rdReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/blobs/read?path=/tmp/x", nil)
	rdReq.Header.Set("Authorization", "Bearer secret-test-token-123")
	rdOK, err := http.DefaultClient.Do(rdReq)
	if err != nil {
		t.Fatalf("auth read: %v", err)
	}
	rdBytes, _ := io.ReadAll(rdOK.Body)
	rdOK.Body.Close()
	if rdOK.StatusCode != http.StatusOK || string(rdBytes) != "blob-bytes" || blob.reads.Load() != 1 {
		t.Fatalf("unexpected blob read: status=%d body=%q reads=%d", rdOK.StatusCode, string(rdBytes), blob.reads.Load())
	}
}

func TestQueryTokenAllowedWhenConfigured(t *testing.T) {
	_, srv, _, _, _, _ := newTestGateway(t, true, 64)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws?token=secret-test-token-123"
	conn := dialWS(t, wsURL, "")
	sendEnv(t, conn, protocol.Envelope{T: "req", ID: "h1", Method: "relay.hello"})
	resp := readEnv(t, conn)
	if resp.T != "res" || resp.ID != "h1" || resp.OK == nil || !*resp.OK {
		t.Fatalf("unexpected relay.hello resp: %+v", resp)
	}
}

func TestAllRPCMethodsAndIdempotency(t *testing.T) {
	_, srv, herdr, watcher, _, _ := newTestGateway(t, false, 64)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws"
	conn := dialWS(t, wsURL, "secret-test-token-123")

	rpcCases := []struct {
		id     string
		method string
		params any
		idem   string
	}{
		{"1", "relay.hello", nil, ""},
		{"2", "herdr.rpc", map[string]any{"method": "pane.send_reply", "params": map[string]any{"text": "hi"}, "session": "main"}, "idem-abc"},
		{"3", "herdr.rpc", map[string]any{"method": "pane.send_reply", "params": map[string]any{"text": "hi"}, "session": "main"}, "idem-abc"},
		{"4", "herdr.sessions", nil, ""},
		{"5", "fs.stat", map[string]any{"path": "/Users/test/a.txt"}, ""},
		{"6", "fs.list", map[string]any{"path": "/Users/test"}, ""},
		{"7", "fs.read_chunk", map[string]any{"path": "/Users/test/a.txt", "offset": 10, "max_bytes": 1024, "align": true}, ""},
		{"8", "fs.read_binary", map[string]any{"path": "/Users/test/a.png", "max_bytes": 2048}, ""},
		{"9", "fs.mkdir", map[string]any{"path": "/Users/test/newdir"}, ""},
		{"10", "fs.watch", map[string]any{"pane_id": "p1", "path": "/Users/test/t.jsonl"}, ""},
		{"11", "fs.unwatch", map[string]any{"pane_id": "p1"}, ""},
		{"12", "workspace.files", map[string]any{"cwd": "/Users/test/proj", "max_files": 50}, ""},
		{"13", "workspace.read_file", map[string]any{"cwd": "/Users/test/proj", "rel_path": "README.md"}, ""},
		{"14", "workspace.git_status", map[string]any{"cwd": "/Users/test/proj"}, ""},
		{"15", "workspace.git_diff", map[string]any{"cwd": "/Users/test/proj", "file_path": "README.md"}, ""},
		{"16", "workspace.index_projects", map[string]any{"roots": []string{"/Users/test"}, "max_depth": 2}, ""},
		{"17", "workspace.probe_icons", map[string]any{"cwds": []string{"/Users/test/proj"}}, ""},
		{"18", "sqlite.query", map[string]any{"db_path": "/Users/test/db.sqlite", "sql": "SELECT 1"}, ""},
		{"19", "host.exec_ro", map[string]any{"cmd": "uname -a", "timeout_ms": 2000}, ""},
	}

	for _, tc := range rpcCases {
		var raw json.RawMessage
		if tc.params != nil {
			raw, _ = json.Marshal(tc.params)
		}
		sendEnv(t, conn, protocol.Envelope{
			T:      "req",
			ID:     tc.id,
			Method: tc.method,
			Idem:   tc.idem,
			Params: raw,
		})
		resp := readEnv(t, conn)
		if resp.T != "res" || resp.ID != tc.id || resp.OK == nil || !*resp.OK {
			t.Fatalf("method %s (id=%s) failed: %+v", tc.method, tc.id, resp)
		}
	}

	// Idempotency: calls #2 and #3 shared "idem-abc", so herdr.Call must execute only once.
	if got := herdr.callCount.Load(); got != 1 {
		t.Fatalf("expected idempotency cache to deduplicate herdr.rpc to 1 call, got %d", got)
	}

	// Watcher should be empty after watch -> unwatch
	watcher.mu.Lock()
	watchLen := len(watcher.watched)
	watcher.mu.Unlock()
	if watchLen != 0 {
		t.Fatalf("expected 0 active watches after unwatch, got %d", watchLen)
	}

	// Unknown method returns method_not_found
	sendEnv(t, conn, protocol.Envelope{T: "req", ID: "bad1", Method: "does.not.exist"})
	badResp := readEnv(t, conn)
	if badResp.OK == nil || *badResp.OK || badResp.Code != "method_not_found" {
		t.Fatalf("expected method_not_found, got %+v", badResp)
	}
}

func TestBroadcastAndResumeReplayWithGap(t *testing.T) {
	gw, srv, _, _, _, _ := newTestGateway(t, false, 4)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws"

	// Connect client 1 and verify live BroadcastEvent delivery.
	c1 := dialWS(t, wsURL, "secret-test-token-123")
	seq1 := gw.BroadcastEvent("pane.updated", map[string]any{"pane_id": "p1"})
	seq2 := gw.BroadcastEvent("transcript.delta", map[string]any{"pane_id": "p1", "n": 2})

	e1 := readEnv(t, c1)
	e2 := readEnv(t, c1)
	if e1.T != "evt" || e1.Seq != seq1 || e1.Event != "pane.updated" {
		t.Fatalf("unexpected live evt 1: %+v", e1)
	}
	if e2.T != "evt" || e2.Seq != seq2 || e2.Event != "transcript.delta" {
		t.Fatalf("unexpected live evt 2: %+v", e2)
	}

	// Connect client 2 and resume from seq1 -> should replay seq2 with gap=false.
	c2 := dialWS(t, wsURL, "secret-test-token-123")
	params, _ := json.Marshal(map[string]any{"last_seq": seq1})
	sendEnv(t, c2, protocol.Envelope{T: "req", ID: "r1", Method: "relay.resume", Params: params})

	replayed := readEnv(t, c2)
	if replayed.T != "evt" || replayed.Seq != seq2 {
		t.Fatalf("expected replayed seq %d, got %+v", seq2, replayed)
	}
	res := readEnv(t, c2)
	if res.T != "res" || res.ID != "r1" || res.OK == nil || !*res.OK {
		t.Fatalf("unexpected resume response: %+v", res)
	}
	var resBody struct {
		Replayed  int    `json:"replayed"`
		Gap       bool   `json:"gap"`
		LatestSeq uint64 `json:"latest_seq"`
	}
	_ = json.Unmarshal(res.Result, &resBody)
	if resBody.Replayed != 1 || resBody.Gap || resBody.LatestSeq != seq2 {
		t.Fatalf("unexpected resume stats: %+v", resBody)
	}

	// Overflow ring (capacity=4) by broadcasting 5 more events -> seq 3..7.
	for i := 3; i <= 7; i++ {
		gw.BroadcastEvent("tick", map[string]any{"i": i})
	}
	// New client resuming from seq 1 must observe gap=true and 4 replayed events (seq 4..7).
	c3 := dialWS(t, wsURL, "secret-test-token-123")
	params3, _ := json.Marshal(map[string]any{"last_seq": 1})
	sendEnv(t, c3, protocol.Envelope{T: "req", ID: "r2", Method: "relay.resume", Params: params3})
	for expectedSeq := uint64(4); expectedSeq <= 7; expectedSeq++ {
		ev := readEnv(t, c3)
		if ev.T != "evt" || ev.Seq != expectedSeq {
			t.Fatalf("expected seq %d, got %+v", expectedSeq, ev)
		}
	}
	res2 := readEnv(t, c3)
	_ = json.Unmarshal(res2.Result, &resBody)
	if !resBody.Gap || resBody.Replayed != 4 || resBody.LatestSeq != 7 {
		t.Fatalf("expected gap=true replayed=4 latest=7, got %+v", resBody)
	}
}

func TestPtyDispatchStreamBackpressureAndCleanup(t *testing.T) {
	_, srv, _, _, pty, _ := newTestGateway(t, false, 32)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws"
	conn := dialWS(t, wsURL, "secret-test-token-123")

	// Open PTY
	sendEnv(t, conn, protocol.Envelope{
		T:        "pty.open",
		ID:       "open1",
		SID:      "s1",
		PaneID:   "pane-9",
		Cols:     120,
		Rows:     40,
		Takeover: true,
	})
	// Expect pty.status(live=true) and res(id=open1)
	seenStatus := false
	seenRes := false
	for i := 0; i < 2; i++ {
		f := readEnv(t, conn)
		if f.T == "pty.status" && f.Live != nil && *f.Live {
			seenStatus = true
		} else if f.T == "res" && f.ID == "open1" && f.OK != nil && *f.OK {
			seenRes = true
		}
	}
	if !seenStatus || !seenRes {
		t.Fatalf("expected both pty.status and open ack, got status=%v res=%v", seenStatus, seenRes)
	}

	// Send base64 input, keys, resize, scroll
	sendEnv(t, conn, protocol.Envelope{
		T:    "pty.in",
		ID:   "in1",
		SID:  "s1",
		Enc:  "base64",
		Data: base64.StdEncoding.EncodeToString([]byte("ls -la\n")),
	})
	if r := readEnv(t, conn); r.ID != "in1" || r.OK == nil || !*r.OK {
		t.Fatalf("pty.in failed: %+v", r)
	}

	sendEnv(t, conn, protocol.Envelope{T: "pty.keys", ID: "k1", SID: "s1", Keys: []string{"C-c"}})
	if r := readEnv(t, conn); r.ID != "k1" || r.OK == nil || !*r.OK {
		t.Fatalf("pty.keys failed: %+v", r)
	}

	sendEnv(t, conn, protocol.Envelope{T: "pty.resize", ID: "rs1", SID: "s1", Cols: 100, Rows: 30})
	if r := readEnv(t, conn); r.ID != "rs1" || r.OK == nil || !*r.OK {
		t.Fatalf("pty.resize failed: %+v", r)
	}

	sendEnv(t, conn, protocol.Envelope{T: "pty.scroll", ID: "sc1", SID: "s1", Dir: "up", Lines: 5})
	if r := readEnv(t, conn); r.ID != "sc1" || r.OK == nil || !*r.OK {
		t.Fatalf("pty.scroll failed: %+v", r)
	}

	// Emit a stream frame from PTY and verify delivery
	pty.mu.Lock()
	cb := pty.onFrames["s1"]
	pty.mu.Unlock()
	cb(protocol.Envelope{T: "pty.frame", SID: "s1", PaneID: "pane-9", Enc: "ansi_b64", Data: "aGk="})
	frame := readEnv(t, conn)
	if frame.T != "pty.frame" || frame.Data != "aGk=" {
		t.Fatalf("unexpected pty.frame: %+v", frame)
	}

	// Close WS without explicit pty.close -> gateway must automatically clean up s1!
	_ = conn.Close(websocket.StatusNormalClosure, "bye")

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		pty.mu.Lock()
		closedCount := len(pty.closedSIDs)
		pty.mu.Unlock()
		if closedCount > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	pty.mu.Lock()
	defer pty.mu.Unlock()
	if len(pty.inputs) != 1 || pty.inputs[0] != "s1:ls -la\n" {
		t.Fatalf("unexpected pty inputs: %#v", pty.inputs)
	}
	if len(pty.keys) != 1 || len(pty.resizes) != 1 || len(pty.scrolls) != 1 {
		t.Fatalf("unexpected pty control calls: keys=%v resizes=%v scrolls=%v", pty.keys, pty.resizes, pty.scrolls)
	}
	if len(pty.closedSIDs) != 1 || pty.closedSIDs[0] != "s1" {
		t.Fatalf("expected s1 to be cleaned up on disconnect, got %#v", pty.closedSIDs)
	}
}

func TestStreamDropOldestNeverBlocks(t *testing.T) {
	c := &wsClient{
		done:     make(chan struct{}),
		ctrlCh:   make(chan protocol.Envelope, 4),
		streamCh: make(chan protocol.Envelope, 3),
	}
	for i := 1; i <= 10; i++ {
		c.sendStream(protocol.Envelope{T: "pty.frame", Seq: uint64(i)})
	}
	// Channel capacity is 3; oldest frames should have been dropped, retaining 8, 9, 10.
	got := []uint64{}
	for len(c.streamCh) > 0 {
		got = append(got, (<-c.streamCh).Seq)
	}
	if len(got) != 3 || got[0] != 8 || got[1] != 9 || got[2] != 10 {
		t.Fatalf("expected drop-oldest to keep [8 9 10], got %v", got)
	}
}

func TestConfigLoadCreateAndPairURI(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "herdr-molly-relay", "config.json")

	cfg, resolved, created, err := config.LoadOrCreate(cfgPath)
	if err != nil {
		t.Fatalf("LoadOrCreate: %v", err)
	}
	if !created || resolved != cfgPath {
		t.Fatalf("expected created=true path=%s, got created=%v path=%s", cfgPath, created, resolved)
	}
	if len(cfg.Token) != 64 || cfg.Port != 18735 || cfg.Bind != "0.0.0.0" || cfg.UploadRoot != "/tmp/herdr-uploads" {
		t.Fatalf("unexpected default config: %+v", cfg)
	}
	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatalf("stat config: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions, got %o", info.Mode().Perm())
	}

	// Reload preserves token
	cfg2, _, created2, err := config.LoadOrCreate(cfgPath)
	if err != nil {
		t.Fatalf("reload config: %v", err)
	}
	if created2 || cfg2.Token != cfg.Token {
		t.Fatalf("expected same token on reload, got created=%v tok=%s", created2, cfg2.Token)
	}

	uri := config.BuildPairURI("100.64.1.2", 18735, "tok123", "My MacBook Pro")
	want := "molly-herdr://relay?host=100.64.1.2:18735&token=tok123&label=My+MacBook+Pro"
	if uri != want {
		t.Fatalf("BuildPairURI = %q, want %q", uri, want)
	}

	addrs := config.DetectBestAddresses()
	if addrs.PreferredHost() == "" {
		t.Fatalf("expected non-empty preferred host")
	}
}
