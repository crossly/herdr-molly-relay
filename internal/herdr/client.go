package herdr

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultProbeTimeout       = 1 * time.Second
	defaultCallDialTimeout    = 3 * time.Second
	defaultEnsureTimeout      = 3 * time.Second
	defaultEnsurePollInterval = 100 * time.Millisecond
	defaultEventBackoffMin    = 200 * time.Millisecond
	defaultEventBackoffMax    = 3 * time.Second

	scannerInitBufBytes = 64 * 1024
	scannerMaxBufBytes  = 8 * 1024 * 1024 // 8 MiB max single JSON-RPC line
)

// PingInfo describes the Herdr server version and protocol level returned by ping.
type PingInfo struct {
	Version  string `json:"version"`
	Protocol int    `json:"protocol"`
}

// SessionInfo describes a discovered Herdr Unix socket session.
type SessionInfo struct {
	Name       string `json:"name"`
	SocketPath string `json:"socket_path"`
	Active     bool   `json:"active"`
}

// RpcError represents a structured RPC error returned by the Herdr server so callers
// can inspect and preserve machine-readable error codes such as "method_unsupported".
type RpcError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *RpcError) Error() string {
	if e == nil {
		return "<nil>"
	}
	switch {
	case e.Code != "" && e.Message != "":
		return fmt.Sprintf("herdr rpc error (%s): %s", e.Code, e.Message)
	case e.Message != "":
		return fmt.Sprintf("herdr rpc error: %s", e.Message)
	case e.Code != "":
		return fmt.Sprintf("herdr rpc error (%s)", e.Code)
	default:
		return "herdr rpc error"
	}
}

// ErrorCode returns the machine-readable Herdr RPC error code.
func (e *RpcError) ErrorCode() string {
	if e == nil {
		return ""
	}
	return e.Code
}

// ErrorMessage returns the human-readable Herdr RPC error message.
func (e *RpcError) ErrorMessage() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// Client communicates with the local Herdr daemon over its newline-delimited JSON
// Unix domain socket (Protocol 22).
type Client struct {
	sockPath string
	herdrBin string

	reqSeq   atomic.Uint64
	ensureMu sync.Mutex

	// Timing knobs (unexported; defaulted in NewClient and overridable in tests).
	ensureTimeout      time.Duration
	ensurePollInterval time.Duration
	eventBackoffMin    time.Duration
	eventBackoffMax    time.Duration
}

// NewClient constructs a Herdr Unix socket RPC client.
func NewClient(sockPath, herdrBin string) *Client {
	sockPath = strings.TrimSpace(sockPath)
	if sockPath == "" {
		sockPath = defaultSocketPath()
	}
	herdrBin = strings.TrimSpace(herdrBin)
	if herdrBin == "" {
		herdrBin = resolveDefaultHerdrBin()
	}
	return &Client{
		sockPath:           sockPath,
		herdrBin:           herdrBin,
		ensureTimeout:      defaultEnsureTimeout,
		ensurePollInterval: defaultEnsurePollInterval,
		eventBackoffMin:    defaultEventBackoffMin,
		eventBackoffMax:    defaultEventBackoffMax,
	}
}

// SocketPath returns the configured default Herdr Unix socket path.
func (c *Client) SocketPath() string {
	return c.sockPath
}

// HerdrBin returns the configured path to the herdr binary.
func (c *Client) HerdrBin() string {
	return c.herdrBin
}

// EnsureServer verifies that the Herdr Unix socket is reachable; if not, it starts
// `<herdrBin> server` detached in its own session and polls up to 3s for readiness.
func (c *Client) EnsureServer(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.probeSocket(ctx, c.sockPath, defaultProbeTimeout); err == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	c.ensureMu.Lock()
	defer c.ensureMu.Unlock()

	// Re-check after acquiring the lock in case another goroutine started the server.
	if err := c.probeSocket(ctx, c.sockPath, defaultProbeTimeout); err == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.herdrBin == "" {
		return errors.New("herdr binary path is not configured")
	}

	// Start detached (do not bind cmd lifecycle to ctx so cancelling EnsureServer
	// does not terminate the background daemon).
	cmd := exec.Command(c.herdrBin, "server")
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start herdr server (%s): %w", c.herdrBin, err)
	}
	// Reap asynchronously so early exits do not leave zombie processes.
	go func() {
		_ = cmd.Wait()
	}()

	timeout := c.ensureTimeout
	if timeout <= 0 {
		timeout = defaultEnsureTimeout
	}
	pollInterval := c.ensurePollInterval
	if pollInterval <= 0 {
		pollInterval = defaultEnsurePollInterval
	}

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, statErr := os.Stat(c.sockPath); statErr == nil {
			if err := c.probeSocket(ctx, c.sockPath, 500*time.Millisecond); err == nil {
				return nil
			} else {
				lastErr = err
			}
		} else {
			lastErr = statErr
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("herdr server socket %s not ready within %s: %w", c.sockPath, timeout, lastErr)
		}
		if !sleepWithContext(ctx, pollInterval) {
			return ctx.Err()
		}
	}
}

type rpcRequest struct {
	ID     string          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	ID     string          `json:"id"`
	OK     *bool           `json:"ok,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  json.RawMessage `json:"error,omitempty"`
}

type rpcErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Error   string `json:"error"`
	Msg     string `json:"msg"`
}

// Ping queries the Herdr daemon with method "ping" and parses version & protocol info.
func (c *Client) Ping(ctx context.Context) (*PingInfo, error) {
	raw, err := c.Call(ctx, "ping", json.RawMessage(`{}`), "")
	if err != nil {
		return nil, err
	}
	info, err := parsePingInfo(raw)
	if err != nil {
		return nil, fmt.Errorf("parse ping response: %w", err)
	}
	return info, nil
}

// Call executes a single newline-delimited JSON-RPC request against the Herdr Unix socket.
// If session is non-empty and not "default", it resolves the corresponding session socket.
func (c *Client) Call(ctx context.Context, method string, params json.RawMessage, session string) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	method = strings.TrimSpace(method)
	if method == "" {
		return nil, &RpcError{Code: "invalid_request", Message: "method must not be empty"}
	}

	sockPath, err := c.resolveSocketPath(session)
	if err != nil {
		return nil, err
	}

	conn, err := dialUnixContext(ctx, sockPath, defaultCallDialTimeout)
	if err != nil {
		return nil, fmt.Errorf("dial herdr socket %s: %w", sockPath, err)
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	normParams, err := normalizeParams(params)
	if err != nil {
		return nil, &RpcError{Code: "invalid_request", Message: fmt.Sprintf("invalid params json: %v", err)}
	}

	req := rpcRequest{
		ID:     fmt.Sprintf("r-%d", c.reqSeq.Add(1)),
		Method: method,
		Params: normParams,
	}
	wire, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal rpc request: %w", err)
	}
	wire = append(wire, '\n')

	if err := writeFull(conn, wire); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("write rpc request (%s): %w", method, err)
	}

	scanner := newLargeScanner(conn)
	if !scanner.Scan() {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if scanErr := scanner.Err(); scanErr != nil {
			if errors.Is(scanErr, os.ErrDeadlineExceeded) {
				if _, has := ctx.Deadline(); has {
					return nil, context.DeadlineExceeded
				}
			}
			return nil, fmt.Errorf("read rpc response (%s): %w", method, scanErr)
		}
		return nil, fmt.Errorf("read rpc response (%s): %w", method, io.EOF)
	}

	line := append([]byte(nil), scanner.Bytes()...)
	return parseRPCResponse(line)
}

// ListSessions discovers Herdr Unix socket sessions in the Herdr config directory
// (and via `herdr session list --json` when targeting the default config directory)
// and probes each socket to determine whether it is currently active.
func (c *Client) ListSessions(ctx context.Context) ([]SessionInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	bySocket := make(map[string]SessionInfo)
	addCandidate := func(name, sock string) {
		sock = filepath.Clean(strings.TrimSpace(sock))
		name = strings.TrimSpace(name)
		if sock == "" || name == "" {
			return
		}
		if existing, ok := bySocket[sock]; ok {
			// Prefer "default" over derived filename for the primary socket.
			if existing.Name != "default" && name == "default" {
				existing.Name = "default"
				bySocket[sock] = existing
			}
			return
		}
		bySocket[sock] = SessionInfo{
			Name:       name,
			SocketPath: sock,
		}
	}

	cleanPrimary := filepath.Clean(c.sockPath)
	if cleanPrimary != "" {
		addCandidate("default", cleanPrimary)
	}

	dir := filepath.Dir(cleanPrimary)
	if entries, err := os.ReadDir(dir); err == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !strings.HasSuffix(name, ".sock") {
				continue
			}
			// Skip client UI sockets (e.g. herdr-client.sock).
			if strings.HasSuffix(name, "-client.sock") {
				continue
			}
			full := filepath.Join(dir, name)
			sessName := strings.TrimSuffix(name, ".sock")
			if filepath.Clean(full) == cleanPrimary || name == "herdr.sock" {
				sessName = "default"
			}
			addCandidate(sessName, full)
		}
	}

	// Also check <dir>/sessions/<name>/herdr.sock if present.
	sessionsSubdir := filepath.Join(dir, "sessions")
	if subEntries, err := os.ReadDir(sessionsSubdir); err == nil {
		for _, entry := range subEntries {
			if !entry.IsDir() {
				continue
			}
			candSock := filepath.Join(sessionsSubdir, entry.Name(), "herdr.sock")
			if _, statErr := os.Stat(candSock); statErr == nil {
				addCandidate(entry.Name(), candSock)
			}
		}
	}

	// When using the standard ~/.config/herdr/herdr.sock, also merge `herdr session list --json`.
	if c.herdrBin != "" && cleanPrimary == filepath.Clean(defaultSocketPath()) {
		if cliSessions, err := c.listSessionsViaCLI(ctx); err == nil {
			for _, s := range cliSessions {
				addCandidate(s.Name, s.SocketPath)
			}
		}
	}

	out := make([]SessionInfo, 0, len(bySocket))
	for _, info := range bySocket {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		info.Active = c.probeSocket(ctx, info.SocketPath, 300*time.Millisecond) == nil
		out = append(out, info)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Name == "default" && out[j].Name != "default" {
			return true
		}
		if out[j].Name == "default" && out[i].Name != "default" {
			return false
		}
		return out[i].Name < out[j].Name
	})

	return out, nil
}

// StartEventLoop runs in a goroutine until ctx is cancelled, maintaining ONE persistent Unix
// socket `events.subscribe` stream and calling `onEvent(eventKind, rawPayload)` for every event.
// Automatically reconnects with exponential backoff (200ms -> 3s) if herdr daemon restarts.
func (c *Client) StartEventLoop(ctx context.Context, onEvent func(eventKind string, payload json.RawMessage)) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	go c.runEventLoop(ctx, onEvent)
}

// Protocol 22 internally-tagged global Subscription variants (no pane_id required).
var protocol22GlobalSubscriptions = []map[string]string{
	{"type": "workspace.created"},
	{"type": "workspace.updated"},
	{"type": "workspace.metadata_updated"},
	{"type": "workspace.renamed"},
	{"type": "workspace.moved"},
	{"type": "workspace.reordered"},
	{"type": "workspace.closed"},
	{"type": "workspace.focused"},
	{"type": "worktree.created"},
	{"type": "worktree.opened"},
	{"type": "worktree.removed"},
	{"type": "tab.created"},
	{"type": "tab.closed"},
	{"type": "tab.focused"},
	{"type": "tab.renamed"},
	{"type": "tab.moved"},
	{"type": "pane.created"},
	{"type": "pane.closed"},
	{"type": "pane.updated"},
	{"type": "pane.focused"},
	{"type": "pane.moved"},
	{"type": "pane.exited"},
	{"type": "pane.agent_detected"},
	{"type": "layout.updated"},
}

// Legacy string-list subscriptions used as an automatic fallback if a server rejects
// Protocol 22 internally-tagged Subscription objects.
var legacyStringSubscriptions = []string{
	"workspace.changed",
	"tab.changed",
	"pane.changed",
	"pane.output",
	"agent.status",
	"session.changed",
}

func (c *Client) runEventLoop(ctx context.Context, onEvent func(eventKind string, payload json.RawMessage)) {
	minBackoff := c.eventBackoffMin
	if minBackoff <= 0 {
		minBackoff = defaultEventBackoffMin
	}
	maxBackoff := c.eventBackoffMax
	if maxBackoff <= 0 {
		maxBackoff = defaultEventBackoffMax
	}
	if maxBackoff < minBackoff {
		maxBackoff = minBackoff
	}

	backoff := minBackoff
	useLegacyStrings := false

	for {
		if ctx.Err() != nil {
			return
		}

		established, tryFallback, _ := c.subscribeOnce(ctx, onEvent, useLegacyStrings)
		if ctx.Err() != nil {
			return
		}

		// If the server explicitly rejected Protocol 22 typed Subscription objects with a
		// schema/type/invalid-params RPC error before establishing the stream, immediately
		// retry once with legacy string names.
		if !established && tryFallback && !useLegacyStrings {
			useLegacyStrings = true
			continue
		}

		if established {
			// Reset backoff and prefer Protocol 22 again on reconnect so a daemon upgrade
			// or transient legacy session never permanently locks out Protocol 22.
			backoff = minBackoff
			useLegacyStrings = false
		} else if useLegacyStrings {
			// Legacy attempt failed to establish (either schema rejection or transient error);
			// alternate back to Protocol 22 on the next attempt after backoff.
			useLegacyStrings = false
		}

		if !sleepWithContext(ctx, backoff) {
			return
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

type eventWireFrame struct {
	ID      string          `json:"id,omitempty"`
	OK      *bool           `json:"ok,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
	Event   json.RawMessage `json:"event,omitempty"`
	Kind    string          `json:"kind,omitempty"`
	Type    string          `json:"type,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func (c *Client) subscribeOnce(
	ctx context.Context,
	onEvent func(eventKind string, payload json.RawMessage),
	useLegacyStrings bool,
) (established bool, tryFallback bool, err error) {
	conn, err := dialUnixContext(ctx, c.sockPath, defaultCallDialTimeout)
	if err != nil {
		return false, false, err
	}
	defer conn.Close()

	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	})
	defer stopCancel()

	var subsPayload any
	if useLegacyStrings {
		subsPayload = map[string]any{"subscriptions": legacyStringSubscriptions}
	} else {
		subsPayload = map[string]any{"subscriptions": protocol22GlobalSubscriptions}
	}
	paramsBytes, err := json.Marshal(subsPayload)
	if err != nil {
		return false, false, err
	}

	reqID := fmt.Sprintf("ev-%d", c.reqSeq.Add(1))
	req := rpcRequest{
		ID:     reqID,
		Method: "events.subscribe",
		Params: json.RawMessage(paramsBytes),
	}
	wire, err := json.Marshal(req)
	if err != nil {
		return false, false, err
	}
	wire = append(wire, '\n')

	if err := writeFull(conn, wire); err != nil {
		return false, false, err
	}

	scanner := newLargeScanner(conn)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return established, false, ctx.Err()
		}

		trimmed := bytes.TrimSpace(scanner.Bytes())
		if len(trimmed) == 0 {
			continue
		}
		// Copy bytes out of scanner's reusable buffer before parsing/forwarding.
		line := append([]byte(nil), trimmed...)

		var frame eventWireFrame
		if uErr := json.Unmarshal(line, &frame); uErr != nil {
			continue
		}

		// Handle RPC error frame; only trigger legacy fallback when the error explicitly
		// indicates a subscription schema/type/invalid-params rejection.
		if hasJSONValue(frame.Error) || (frame.OK != nil && !*frame.OK) {
			rpcErr := parseRPCError(frame.Error)
			return established, !established && isSubscriptionSchemaError(rpcErr), rpcErr
		}

		// Skip initial subscription_started acknowledgement and pure pong control frames.
		if isSubscriptionAck(reqID, &frame) {
			established = true
			continue
		}
		if isPongControlFrame(&frame) {
			continue
		}

		eventKind, payload := extractEvent(&frame, line)
		if eventKind == "" {
			continue
		}
		if eventKind == "subscription_started" {
			established = true
			continue
		}
		if eventKind == "pong" {
			continue
		}

		established = true
		if onEvent != nil {
			onEvent(eventKind, payload)
		}
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		return established, false, ctxErr
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return established, false, scanErr
	}
	return established, false, io.EOF
}

// isSubscriptionSchemaError reports whether err is a structured RPC rejection
// indicating a subscription schema, type, or parameter shape mismatch (as opposed
// to transient socket EOF, timeout, or server-side errors).
func isSubscriptionSchemaError(err error) bool {
	if err == nil {
		return false
	}
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) {
		return false
	}
	code := strings.ToLower(strings.TrimSpace(rpcErr.Code))
	switch code {
	case "invalid_params", "invalid_arguments", "invalid_argument",
		"parse_error", "schema_error", "type_error", "deserialize_error",
		"validation_error":
		return true
	}

	msg := strings.ToLower(strings.TrimSpace(rpcErr.Message))
	for _, needle := range []string{
		"expected string",
		"expected a string",
		"string array",
		"must be a string",
		"invalid type",
		"invalid_type",
		"type mismatch",
		"invalid params",
		"invalid_params",
		"schema",
		"deserialize",
		"unmarshal",
		"unknown variant",
		"did not match any variant",
		"invalid subscription",
		"unsupported subscription",
		"missing field",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func isSubscriptionAck(reqID string, frame *eventWireFrame) bool {
	if hasJSONValue(frame.Event) || frame.Kind != "" {
		return false
	}
	if frame.Type == "subscription_started" {
		return true
	}
	if frame.ID != "" && frame.ID == reqID {
		if hasJSONValue(frame.Result) || (frame.OK != nil && *frame.OK) {
			return true
		}
	}
	if hasJSONValue(frame.Result) {
		var res struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(frame.Result, &res) == nil && res.Type == "subscription_started" {
			return true
		}
	}
	return false
}

func isPongControlFrame(frame *eventWireFrame) bool {
	if hasJSONValue(frame.Event) || frame.Kind != "" {
		return false
	}
	if frame.Type == "pong" {
		return true
	}
	if hasJSONValue(frame.Result) {
		var res struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(frame.Result, &res) == nil && res.Type == "pong" {
			return true
		}
	}
	return false
}

// extractEvent extracts the canonical event kind across all 4 Herdr serde event shapes
// while preserving the FULL unstripped raw Herdr event JSON object as payload:
//  1. Adjacently tagged string: {"event":"pane_scroll_changed","data":{...}}
//  2. Internally tagged type:   {"type":"pane_output_matched","pane_id":"w1:p1",...}
//  3. Nested object under event: {"event":{"type":"pane_scroll_changed","data":{...}}}
//  4. Externally tagged enum:   {"pane_scroll_changed":{"pane_id":"w1:p1",...}}
func extractEvent(frame *eventWireFrame, rawLine []byte) (string, json.RawMessage) {
	kind := firstNonEmpty(
		extractEventKindFromRaw(frame.Event),
		frame.Kind,
		frame.Type,
	)
	if kind == "" {
		kind = extractSingleKeyEnum(rawLine)
	}
	if kind == "" {
		for _, innerRaw := range []json.RawMessage{frame.Data, frame.Payload, frame.Params} {
			if !hasJSONValue(innerRaw) {
				continue
			}
			var inner struct {
				Type string `json:"type"`
				Kind string `json:"kind"`
			}
			if json.Unmarshal(innerRaw, &inner) == nil {
				if k := firstNonEmpty(inner.Type, inner.Kind); k != "" {
					kind = strings.TrimSpace(k)
					break
				}
			}
		}
	}
	return kind, append(json.RawMessage(nil), rawLine...)
}

func extractEventKindFromRaw(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return strings.TrimSpace(s)
		}
		return ""
	}
	if trimmed[0] == '{' {
		var nested struct {
			Type  string          `json:"type"`
			Kind  string          `json:"kind"`
			Event json.RawMessage `json:"event"`
		}
		if json.Unmarshal(trimmed, &nested) == nil {
			if k := firstNonEmpty(nested.Type, nested.Kind); k != "" {
				return strings.TrimSpace(k)
			}
			if hasJSONValue(nested.Event) {
				if k := extractEventKindFromRaw(nested.Event); k != "" {
					return k
				}
			}
		}
		if k := extractSingleKeyEnum(trimmed); k != "" {
			return k
		}
	}
	return ""
}

func extractSingleKeyEnum(raw []byte) string {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil || len(m) != 1 {
		return ""
	}
	for k := range m {
		k = strings.TrimSpace(k)
		switch k {
		case "", "id", "ok", "result", "error", "event", "kind", "type", "data", "payload", "params":
			return ""
		default:
			return k
		}
	}
	return ""
}

func (c *Client) resolveSocketPath(session string) (string, error) {
	session = strings.TrimSpace(session)
	if session == "" || session == "default" {
		return c.sockPath, nil
	}
	if strings.ContainsAny(session, `/\`) || session == "." || session == ".." {
		return "", &RpcError{
			Code:    "invalid_session",
			Message: fmt.Sprintf("invalid session name %q", session),
		}
	}

	// Primary location: sibling <session>.sock in the same directory as c.sockPath
	// (for default c.sockPath this is ~/.config/herdr/<session>.sock).
	baseDir := filepath.Dir(c.sockPath)
	sibling := filepath.Join(baseDir, session+".sock")
	if _, err := os.Stat(sibling); err == nil {
		return sibling, nil
	}

	// Check named-session subdirectory layout (<dir>/sessions/<session>/herdr.sock).
	subdir := filepath.Join(baseDir, "sessions", session, "herdr.sock")
	if _, err := os.Stat(subdir); err == nil {
		return subdir, nil
	}

	// Check standard ~/.config/herdr/<session>.sock if c.sockPath is elsewhere.
	stdDir := filepath.Dir(defaultSocketPath())
	stdSock := filepath.Join(stdDir, session+".sock")
	if stdSock != sibling {
		if _, err := os.Stat(stdSock); err == nil {
			return stdSock, nil
		}
	}

	return sibling, nil
}

func (c *Client) probeSocket(ctx context.Context, sockPath string, timeout time.Duration) error {
	conn, err := dialUnixContext(ctx, sockPath, timeout)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

func (c *Client) listSessionsViaCLI(ctx context.Context) ([]SessionInfo, error) {
	cliCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	cmd := exec.CommandContext(cliCtx, c.herdrBin, "session", "list", "--json")
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}

	var parsed struct {
		Sessions []struct {
			Name       string `json:"name"`
			Running    bool   `json:"running"`
			SocketPath string `json:"socket_path"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		return nil, err
	}
	res := make([]SessionInfo, 0, len(parsed.Sessions))
	for _, s := range parsed.Sessions {
		if s.Name == "" || s.SocketPath == "" {
			continue
		}
		res = append(res, SessionInfo{
			Name:       s.Name,
			SocketPath: s.SocketPath,
			Active:     s.Running,
		})
	}
	return res, nil
}

func parseRPCResponse(line []byte) (json.RawMessage, error) {
	var resp rpcResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, fmt.Errorf("invalid json rpc response: %w", err)
	}
	if hasJSONValue(resp.Error) {
		return nil, parseRPCError(resp.Error)
	}
	if resp.OK != nil && !*resp.OK {
		return nil, &RpcError{Code: "rpc_error", Message: "herdr request failed"}
	}
	if len(resp.Result) == 0 {
		return json.RawMessage(`{}`), nil
	}
	return append(json.RawMessage(nil), resp.Result...), nil
}

func parseRPCError(raw json.RawMessage) *RpcError {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return &RpcError{Code: "rpc_error", Message: "unknown rpc error"}
	}
	var body rpcErrorBody
	if err := json.Unmarshal(trimmed, &body); err == nil {
		msg := firstNonEmpty(body.Message, body.Error, body.Msg)
		code := body.Code
		if code == "" && msg == "" {
			msg = string(trimmed)
		}
		if code == "" {
			code = "rpc_error"
		}
		return &RpcError{Code: code, Message: msg}
	}
	var str string
	if err := json.Unmarshal(trimmed, &str); err == nil {
		return &RpcError{Code: "rpc_error", Message: str}
	}
	return &RpcError{Code: "rpc_error", Message: string(trimmed)}
}

func parsePingInfo(raw json.RawMessage) (*PingInfo, error) {
	type pingFields struct {
		Version         string          `json:"version"`
		ServerVersion   string          `json:"server_version"`
		Protocol        int             `json:"protocol"`
		ProtocolVersion int             `json:"protocol_version"`
		Result          json.RawMessage `json:"result,omitempty"`
	}
	var f pingFields
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	info := &PingInfo{
		Version:  firstNonEmpty(f.Version, f.ServerVersion),
		Protocol: firstPositive(f.Protocol, f.ProtocolVersion),
	}
	if (info.Version == "" || info.Protocol == 0) && hasJSONValue(f.Result) {
		var nested pingFields
		if err := json.Unmarshal(f.Result, &nested); err == nil {
			if info.Version == "" {
				info.Version = firstNonEmpty(nested.Version, nested.ServerVersion)
			}
			if info.Protocol == 0 {
				info.Protocol = firstPositive(nested.Protocol, nested.ProtocolVersion)
			}
		}
	}
	return info, nil
}

func normalizeParams(params json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(params)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, trimmed); err != nil {
		return nil, err
	}
	return json.RawMessage(compacted.Bytes()), nil
}

func newLargeScanner(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, scannerInitBufBytes), scannerMaxBufBytes)
	return s
}

func dialUnixContext(ctx context.Context, sockPath string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout}
	return d.DialContext(ctx, "unix", sockPath)
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func hasJSONValue(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func firstPositive(vals ...int) int {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

func defaultSocketPath() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(".config", "herdr", "herdr.sock")
	}
	return filepath.Join(home, ".config", "herdr", "herdr.sock")
}

func resolveDefaultHerdrBin() string {
	if p, err := exec.LookPath("herdr"); err == nil && p != "" {
		return p
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		for _, cand := range []string{
			filepath.Join(home, ".local", "bin", "herdr"),
			filepath.Join(home, ".cargo", "bin", "herdr"),
		} {
			if info, err := os.Stat(cand); err == nil && !info.IsDir() {
				return cand
			}
		}
	}
	return "herdr"
}
