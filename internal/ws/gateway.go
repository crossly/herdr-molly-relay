package ws

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/mollystudio/herdr-molly-relay/internal/protocol"
)

const (
	defaultReadLimit           = 8 * 1024 * 1024 // 8 MiB
	defaultCtrlCap             = 256
	defaultStreamCap           = 64
	defaultWriteTimeout        = 8 * time.Second
	defaultHeartbeatInterval   = 15 * time.Second
	defaultHeartbeatTimeout    = 5 * time.Second
	defaultMaxConcurrentRPC    = 16
	defaultMaxConcurrentPtyOps = 16
	defaultEventRingCap        = 512
	defaultIdempotencyTTL      = 60 * time.Second
	maxWatchedPanesPerClient   = 128
	streamOrderedWaitTimeout   = 2 * time.Second
	clientCloseTimeout         = 1 * time.Second
)

// HerdrPingInfo captures the version/protocol metadata reported by herdr.
type HerdrPingInfo struct {
	Version  string `json:"version"`
	Protocol int    `json:"protocol"`
}

// HerdrClient is the narrow interface required from internal/herdr.
type HerdrClient interface {
	Ping(ctx context.Context) (HerdrPingInfo, error)
	Call(ctx context.Context, method string, params json.RawMessage, session string) (json.RawMessage, error)
	ListSessions(ctx context.Context) (any, error)
}

// HostService is the narrow interface required from internal/hostsvc.
type HostService interface {
	HomeDir() string
	ResolveAllowedPath(path string) (string, error)
	Stat(path string) (any, error)
	ListDir(path string) (any, error)
	ReadChunk(path string, offset int64, maxBytes int, align bool) (any, error)
	ReadBinary(path string, maxBytes int) (any, error)
	Mkdir(path string) (any, error)
	ListWorkspaceFiles(ctx context.Context, cwd string, maxFiles int) (any, error)
	ReadWorkspaceFile(cwd string, relPath string) (any, error)
	GitStatus(ctx context.Context, cwd string) (any, error)
	GitDiff(ctx context.Context, cwd string, filePath string) (any, error)
	IndexProjects(ctx context.Context, roots []string, maxDepth int) (any, error)
	ProbeWorkspaceIcons(cwds []string) (any, error)
	SqliteQuery(ctx context.Context, dbPath string, sqlQuery string) (any, error)
	ExecReadOnlyAllowlisted(ctx context.Context, cmd string, timeoutMs int) (any, error)
}

// TranscriptWatcher is the narrow interface required from internal/transcript.
type TranscriptWatcher interface {
	Watch(paneID string, absPath string) error
	Unwatch(paneID string)
}

// PtyController is the narrow interface required from internal/pty.
type PtyController interface {
	Open(ctx context.Context, sid string, paneID string, cols int, rows int, takeover bool, onFrame func(protocol.Envelope)) error
	SendInput(sid string, data string) error
	SendKeys(sid string, keys []string) error
	Resize(sid string, cols int, rows int) error
	Scroll(sid string, dir string, lines int) error
	Close(sid string)
	CloseAll()
}

// PtySessionOpener is an optional extension of PtyController supporting herdr --session.
type PtySessionOpener interface {
	OpenWithSession(ctx context.Context, sid string, paneID string, cols int, rows int, takeover bool, session string, onFrame func(protocol.Envelope)) error
}

type codedError interface {
	ErrorCode() string
	ErrorMessage() string
}

// BlobHandler is the narrow interface required from internal/blob.
type BlobHandler interface {
	HandleUpload(w http.ResponseWriter, r *http.Request)
	HandleRead(w http.ResponseWriter, r *http.Request)
}

// GatewayConfig wires dependencies and tuning parameters into a Gateway.
type GatewayConfig struct {
	Token             string
	AllowQueryToken   bool
	Herdr             HerdrClient
	Host              HostService
	Watcher           TranscriptWatcher
	Pty               PtyController
	Blob              BlobHandler
	EventRingCapacity int
	IdempotencyTTL    time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	WriteTimeout      time.Duration
	MaxConcurrentRPC  int
	Logger            *log.Logger
}

// Gateway serves the HTTP & WebSocket API for herdr-molly-relay.
type Gateway struct {
	token             string
	allowQueryToken   bool
	herdr             HerdrClient
	host              HostService
	watcher           TranscriptWatcher
	pty               PtyController
	blob              BlobHandler
	events            *protocol.EventRing
	idem              *protocol.IdempotencyCache
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
	writeTimeout      time.Duration
	maxConcurrentRPC  int
	logger            *log.Logger

	clientsMu  sync.RWMutex
	clients    map[*wsClient]struct{}
	nextConnID atomic.Uint64

	watchMu   sync.Mutex
	watchRefs map[string]int
}

// NewGateway initializes a Gateway with safe defaults.
func NewGateway(cfg GatewayConfig) *Gateway {
	ringCap := cfg.EventRingCapacity
	if ringCap <= 0 {
		ringCap = defaultEventRingCap
	}
	idemTTL := cfg.IdempotencyTTL
	if idemTTL <= 0 {
		idemTTL = defaultIdempotencyTTL
	}
	hbInterval := cfg.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = defaultHeartbeatInterval
	}
	hbTimeout := cfg.HeartbeatTimeout
	if hbTimeout <= 0 {
		hbTimeout = defaultHeartbeatTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	maxRPC := cfg.MaxConcurrentRPC
	if maxRPC <= 0 {
		maxRPC = defaultMaxConcurrentRPC
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}

	return &Gateway{
		token:             cfg.Token,
		allowQueryToken:   cfg.AllowQueryToken,
		herdr:             cfg.Herdr,
		host:              cfg.Host,
		watcher:           cfg.Watcher,
		pty:               cfg.Pty,
		blob:              cfg.Blob,
		events:            protocol.NewEventRing(ringCap),
		idem:              protocol.NewIdempotencyCache(idemTTL),
		heartbeatInterval: hbInterval,
		heartbeatTimeout:  hbTimeout,
		writeTimeout:      writeTimeout,
		maxConcurrentRPC:  maxRPC,
		logger:            logger,
		clients:           make(map[*wsClient]struct{}),
		watchRefs:         make(map[string]int),
	}
}

// Handler builds the HTTP router exposing /health, /v1/ws, and /v1/blobs/*.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", g.handleHealth)
	mux.HandleFunc("/v1/ws", g.requireAuth(g.handleWS))
	mux.HandleFunc("/v1/blobs/upload", g.requireAuth(g.handleBlobUpload))
	mux.HandleFunc("/v1/blobs/read", g.requireAuth(g.handleBlobRead))
	return mux
}

// ClientCount returns the number of currently connected WebSocket clients.
func (g *Gateway) ClientCount() int {
	g.clientsMu.RLock()
	defer g.clientsMu.RUnlock()
	return len(g.clients)
}

// LatestSeq returns the latest event sequence number recorded in the EventRing.
func (g *Gateway) LatestSeq() uint64 {
	return g.events.LatestSeq()
}

// BroadcastEvent appends an event frame to the shared EventRing and
// non-blockingly fans it out to every connected client's high-priority ctrlCh.
// When a pane.closed / pane_closed event arrives, any transcript watches for
// that pane are automatically cleaned up.
func (g *Gateway) BroadcastEvent(eventKind string, payload any) uint64 {
	env := g.events.Append(eventKind, payload)

	if closedPaneID := extractClosedPaneID(eventKind, env.Params); closedPaneID != "" {
		g.unwatchPaneGlobally(closedPaneID)
	}

	g.clientsMu.RLock()
	snapshot := make([]*wsClient, 0, len(g.clients))
	for c := range g.clients {
		snapshot = append(snapshot, c)
	}
	g.clientsMu.RUnlock()

	for _, c := range snapshot {
		c.sendCtrlNonBlocking(env)
	}
	return env.Seq
}

// CloseAll terminates all active PTY streams and WebSocket client connections concurrently.
func (g *Gateway) CloseAll() {
	if g.pty != nil {
		g.pty.CloseAll()
	}

	g.clientsMu.Lock()
	snapshot := make([]*wsClient, 0, len(g.clients))
	for c := range g.clients {
		snapshot = append(snapshot, c)
		delete(g.clients, c)
	}
	g.clientsMu.Unlock()

	var wg sync.WaitGroup
	for _, c := range snapshot {
		wg.Add(1)
		go func(client *wsClient) {
			defer wg.Done()
			client.closeWithTimeout(websocket.StatusGoingAway, "relay shutting down", clientCloseTimeout)
		}(c)
	}
	wg.Wait()
}

func (g *Gateway) extractBearerHeader(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) < 7 {
		return ""
	}
	if !strings.EqualFold(auth[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(auth[7:])
}

func (g *Gateway) tokenMatches(provided string) bool {
	if g.token == "" || provided == "" {
		return false
	}
	a := sha256.Sum256([]byte(provided))
	b := sha256.Sum256([]byte(g.token))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

func (g *Gateway) authorizeRequest(r *http.Request, allowQuery bool) bool {
	if tok := g.extractBearerHeader(r); tok != "" {
		return g.tokenMatches(tok)
	}
	if allowQuery && g.allowQueryToken {
		if qtok := strings.TrimSpace(r.URL.Query().Get("token")); qtok != "" {
			return g.tokenMatches(qtok)
		}
	}
	return false
}

func (g *Gateway) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !g.authorizeRequest(r, true) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"ok":    false,
				"code":  "unauthorized",
				"error": "invalid or missing bearer token",
			})
			return
		}
		next(w, r)
	}
}

func (g *Gateway) homeDir() string {
	if g.host != nil {
		if h := g.host.HomeDir(); h != "" {
			return h
		}
	}
	if h, err := os.UserHomeDir(); err == nil {
		return h
	}
	return ""
}

func (g *Gateway) pingHerdr(ctx context.Context) HerdrPingInfo {
	if g.herdr == nil {
		return HerdrPingInfo{}
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	info, err := g.herdr.Ping(pctx)
	if err != nil {
		return HerdrPingInfo{}
	}
	return info
}

func (g *Gateway) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{
			"ok":    false,
			"code":  "method_not_allowed",
			"error": "only GET is supported",
		})
		return
	}

	resp := map[string]any{
		"ok":       true,
		"service":  "herdr-molly-relay",
		"protocol": protocol.RelayProtocol,
	}

	// Authenticate /health strictly via Authorization: Bearer <token> header.
	if g.tokenMatches(g.extractBearerHeader(r)) {
		info := g.pingHerdr(r.Context())
		resp["authenticated"] = true
		resp["relay_version"] = protocol.RelayVersion
		resp["herdr_version"] = info.Version
		resp["herdr_protocol"] = info.Protocol
		resp["os"] = runtime.GOOS
		resp["home"] = g.homeDir()
	}

	writeJSON(w, http.StatusOK, resp)
}

func (g *Gateway) handleBlobUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{
			"ok":    false,
			"code":  "method_not_allowed",
			"error": "only POST is supported",
		})
		return
	}
	if g.blob == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":    false,
			"code":  "unavailable",
			"error": "blob service not configured",
		})
		return
	}
	g.blob.HandleUpload(w, r)
}

func (g *Gateway) handleBlobRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{
			"ok":    false,
			"code":  "method_not_allowed",
			"error": "only GET is supported",
		})
		return
	}
	if g.blob == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":    false,
			"code":  "unavailable",
			"error": "blob service not configured",
		})
		return
	}
	g.blob.HandleRead(w, r)
}

func (g *Gateway) handleWS(w http.ResponseWriter, r *http.Request) {
	if !checkWSOrigin(r) {
		log.Printf("rejected WS Origin=%q Host=%q RemoteAddr=%q", r.Header.Get("Origin"), r.Host, r.RemoteAddr)
		writeJSON(w, http.StatusForbidden, map[string]any{
			"ok":    false,
			"code":  "forbidden_origin",
			"error": "cross-origin WebSocket upgrade rejected",
		})
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// Origin has already been explicitly validated above by checkWSOrigin(r);
		// keep InsecureSkipVerify here so Tailscale/LAN IP Host header quirks do
		// not break valid same-host or native-app clients.
		InsecureSkipVerify: true,
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(defaultReadLimit)

	ctx, cancel := context.WithCancel(r.Context())
	client := &wsClient{
		gw:           g,
		connID:       g.nextConnID.Add(1),
		conn:         conn,
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		ctrlCh:       make(chan protocol.Envelope, defaultCtrlCap),
		streamCh:     make(chan protocol.Envelope, defaultStreamCap),
		rpcSem:       make(chan struct{}, g.maxConcurrentRPC),
		ptySem:       make(chan struct{}, defaultMaxConcurrentPtyOps),
		ptySIDs:      make(map[string]uint64),
		ptyOpMu:      make(map[string]*sync.Mutex),
		watchedPanes: make(map[string]struct{}),
	}

	g.registerClient(client)
	defer func() {
		g.unregisterClient(client)
		client.cleanup()
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		client.writeLoop()
	}()
	go func() {
		defer wg.Done()
		client.heartbeatLoop()
	}()

	client.readLoop()
	client.cancel()
	client.signalDone()
	wg.Wait()
}

func checkWSOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		// Native mobile clients (HarmonyOS / iOS / Android) omit Origin.
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") &&
		!strings.EqualFold(u.Scheme, "ws") && !strings.EqualFold(u.Scheme, "wss") {
		return false
	}
	if isLoopbackHost(u.Hostname()) {
		return true
	}
	reqHost := strings.TrimSpace(r.Host)
	if reqHost == "" {
		return false
	}
	if strings.EqualFold(u.Host, reqHost) {
		return true
	}
	// HarmonyOS libwebsockets synthesizes `Origin: http://<target-host>` (omitting the non-default port)
	// when connecting to `ws://<target-host>:18735`. Allow portless same-host Origins while still
	// rejecting mismatched explicit ports (e.g. http://100.64.1.2:9999) and cross-origin hosts.
	if u.Port() == "" {
		reqHostname := reqHost
		if h, _, splitErr := net.SplitHostPort(reqHost); splitErr == nil {
			reqHostname = h
		}
		if strings.EqualFold(strings.Trim(u.Hostname(), "[]"), strings.Trim(reqHostname, "[]")) {
			return true
		}
	}
	return strings.EqualFold(normalizeHostPort(u.Host, u.Scheme), normalizeHostPort(reqHost, u.Scheme))
}

func isLoopbackHost(host string) bool {
	h := strings.Trim(strings.ToLower(strings.TrimSpace(host)), "[]")
	return h == "localhost" || h == "127.0.0.1" || h == "::1"
}

func normalizeHostPort(hostport, scheme string) string {
	h, p, err := net.SplitHostPort(hostport)
	if err != nil {
		h = strings.Trim(hostport, "[]")
		if strings.EqualFold(scheme, "https") || strings.EqualFold(scheme, "wss") {
			p = "443"
		} else {
			p = "80"
		}
	}
	return net.JoinHostPort(strings.ToLower(h), p)
}

func (g *Gateway) registerClient(c *wsClient) {
	g.clientsMu.Lock()
	g.clients[c] = struct{}{}
	g.clientsMu.Unlock()
}

func (g *Gateway) unregisterClient(c *wsClient) {
	g.clientsMu.Lock()
	delete(g.clients, c)
	g.clientsMu.Unlock()
}

func (g *Gateway) watchPaneForClient(c *wsClient, paneID, resolvedPath string) (string, error) {
	g.watchMu.Lock()
	_, already := c.watchedPanes[paneID]
	if !already && len(c.watchedPanes) >= maxWatchedPanesPerClient {
		g.watchMu.Unlock()
		return "watch_limit", fmt.Errorf("client exceeded maximum watched panes (%d)", maxWatchedPanesPerClient)
	}
	if !already {
		c.watchedPanes[paneID] = struct{}{}
		g.watchRefs[paneID]++
	}
	g.watchMu.Unlock()

	if err := g.watcher.Watch(paneID, resolvedPath); err != nil {
		if !already {
			g.watchMu.Lock()
			if _, ok := c.watchedPanes[paneID]; ok {
				delete(c.watchedPanes, paneID)
				g.watchRefs[paneID]--
				if g.watchRefs[paneID] <= 0 {
					delete(g.watchRefs, paneID)
				}
			}
			g.watchMu.Unlock()
		}
		return "watch_error", err
	}
	return "", nil
}

func (g *Gateway) unwatchPaneForClient(c *wsClient, paneID string) {
	var shouldUnwatch bool
	g.watchMu.Lock()
	if _, ok := c.watchedPanes[paneID]; ok {
		delete(c.watchedPanes, paneID)
		g.watchRefs[paneID]--
		if g.watchRefs[paneID] <= 0 {
			delete(g.watchRefs, paneID)
			shouldUnwatch = true
		}
	}
	g.watchMu.Unlock()

	if shouldUnwatch && g.watcher != nil {
		g.watcher.Unwatch(paneID)
	}
}

func (g *Gateway) unwatchAllForClient(c *wsClient) {
	var toUnwatch []string
	g.watchMu.Lock()
	for paneID := range c.watchedPanes {
		g.watchRefs[paneID]--
		if g.watchRefs[paneID] <= 0 {
			delete(g.watchRefs, paneID)
			toUnwatch = append(toUnwatch, paneID)
		}
	}
	c.watchedPanes = make(map[string]struct{})
	g.watchMu.Unlock()

	if g.watcher != nil {
		for _, paneID := range toUnwatch {
			g.watcher.Unwatch(paneID)
		}
	}
}

func (g *Gateway) unwatchPaneGlobally(paneID string) {
	var shouldUnwatch bool
	g.clientsMu.RLock()
	g.watchMu.Lock()
	if g.watchRefs[paneID] > 0 {
		delete(g.watchRefs, paneID)
		shouldUnwatch = true
	}
	for c := range g.clients {
		delete(c.watchedPanes, paneID)
	}
	g.watchMu.Unlock()
	g.clientsMu.RUnlock()

	if shouldUnwatch && g.watcher != nil {
		g.watcher.Unwatch(paneID)
	}
}

type wsClient struct {
	gw       *Gateway
	connID   uint64
	conn     *websocket.Conn
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	doneOnce sync.Once
	ctrlCh   chan protocol.Envelope
	streamCh chan protocol.Envelope
	rpcSem   chan struct{}
	ptySem   chan struct{}

	ptyMu   sync.Mutex
	ptyGen  uint64
	ptySIDs map[string]uint64
	ptyOpMu map[string]*sync.Mutex

	// watchedPanes is guarded by gw.watchMu.
	watchedPanes map[string]struct{}

	rpcWG sync.WaitGroup
}

func (c *wsClient) internalPtySID(clientSID string) string {
	return fmt.Sprintf("c%d:%s", c.connID, clientSID)
}

func (c *wsClient) signalDone() {
	c.doneOnce.Do(func() {
		close(c.done)
	})
}

func (c *wsClient) closeWithTimeout(code websocket.StatusCode, reason string, timeout time.Duration) {
	c.cancel()
	c.signalDone()
	done := make(chan struct{})
	go func() {
		_ = c.conn.Close(code, reason)
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		_ = c.conn.CloseNow()
		<-done
	}
}

func (c *wsClient) cleanup() {
	c.cancel()
	c.signalDone()
	c.rpcWG.Wait()

	c.gw.unwatchAllForClient(c)

	c.ptyMu.Lock()
	clientSIDs := make([]string, 0, len(c.ptySIDs))
	for sid := range c.ptySIDs {
		clientSIDs = append(clientSIDs, sid)
	}
	c.ptySIDs = make(map[string]uint64)
	c.ptyOpMu = make(map[string]*sync.Mutex)
	c.ptyMu.Unlock()

	if c.gw.pty != nil {
		for _, clientSID := range clientSIDs {
			c.gw.pty.Close(c.internalPtySID(clientSID))
		}
	}
	_ = c.conn.CloseNow()
}

func (c *wsClient) trackPty(clientSID string) uint64 {
	if clientSID == "" {
		return 0
	}
	c.ptyMu.Lock()
	c.ptyGen++
	gen := c.ptyGen
	c.ptySIDs[clientSID] = gen
	c.ptyMu.Unlock()
	return gen
}

func (c *wsClient) untrackPty(clientSID string) {
	c.untrackPtyGen(clientSID, 0)
}

func (c *wsClient) untrackPtyGen(clientSID string, gen uint64) {
	if clientSID == "" {
		return
	}
	c.ptyMu.Lock()
	if cur, ok := c.ptySIDs[clientSID]; ok && (gen == 0 || cur == gen) {
		delete(c.ptySIDs, clientSID)
	}
	c.ptyMu.Unlock()
}

func (c *wsClient) getPtyOpLock(clientSID string) *sync.Mutex {
	c.ptyMu.Lock()
	defer c.ptyMu.Unlock()
	mu, ok := c.ptyOpMu[clientSID]
	if !ok {
		mu = &sync.Mutex{}
		c.ptyOpMu[clientSID] = mu
	}
	return mu
}

// sendCtrlNonBlocking attempts to enqueue onto ctrlCh without ever blocking the caller.
func (c *wsClient) sendCtrlNonBlocking(env protocol.Envelope) bool {
	select {
	case <-c.done:
		return false
	default:
	}
	select {
	case c.ctrlCh <- env:
		return true
	case <-c.done:
		return false
	default:
		return false
	}
}

// sendCtrl delivers a high-priority control/RPC frame, respecting context cancellation.
func (c *wsClient) sendCtrl(ctx context.Context, env protocol.Envelope) bool {
	select {
	case <-c.done:
		return false
	case <-ctx.Done():
		return false
	case c.ctrlCh <- env:
		return true
	}
}

// sendStream delivers a low-priority stream frame (e.g. PTY output).
// When streamCh is full, the oldest queued frame is dropped so slow clients
// never stall RPC responses or heartbeats.
func (c *wsClient) sendStream(env protocol.Envelope) {
	select {
	case <-c.done:
		return
	default:
	}
	for {
		select {
		case <-c.done:
			return
		case c.streamCh <- env:
			return
		default:
			// Drop oldest frame and retry.
			select {
			case <-c.streamCh:
			case <-c.done:
				return
			default:
			}
		}
	}
}

// sendStreamOrdered delivers a terminal lifecycle frame (e.g. pty.status live=false)
// through streamCh so it stays strictly ordered BEHIND all earlier queued pty.frame
// messages. It waits up to streamOrderedWaitTimeout for capacity so a stalled client
// cannot block PTY teardown indefinitely.
func (c *wsClient) sendStreamOrdered(env protocol.Envelope) bool {
	var ctxDone <-chan struct{}
	if c.ctx != nil {
		ctxDone = c.ctx.Done()
	}
	select {
	case <-c.done:
		return false
	case <-ctxDone:
		return false
	default:
	}

	select {
	case c.streamCh <- env:
		return true
	default:
	}

	timer := time.NewTimer(streamOrderedWaitTimeout)
	defer timer.Stop()
	select {
	case c.streamCh <- env:
		return true
	case <-c.done:
		return false
	case <-ctxDone:
		return false
	case <-timer.C:
		select {
		case <-c.streamCh:
		default:
		}
		select {
		case c.streamCh <- env:
			return true
		case <-c.done:
			return false
		case <-ctxDone:
			return false
		default:
			return false
		}
	}
}

func (c *wsClient) writeLoop() {
	for {
		// Always drain high-priority ctrlCh before touching streamCh.
		select {
		case <-c.done:
			return
		case env := <-c.ctrlCh:
			if err := c.writeEnvelope(env); err != nil {
				c.cancel()
				return
			}
			continue
		default:
		}

		select {
		case <-c.done:
			return
		case env := <-c.ctrlCh:
			if err := c.writeEnvelope(env); err != nil {
				c.cancel()
				return
			}
		case env := <-c.streamCh:
			if err := c.writeEnvelope(env); err != nil {
				c.cancel()
				return
			}
		}
	}
}

func (c *wsClient) writeEnvelope(env protocol.Envelope) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(c.ctx, c.gw.writeTimeout)
	defer cancel()
	return c.conn.Write(wctx, websocket.MessageText, payload)
}

func (c *wsClient) heartbeatLoop() {
	ticker := time.NewTicker(c.gw.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			pctx, cancel := context.WithTimeout(c.ctx, c.gw.heartbeatTimeout)
			err := c.conn.Ping(pctx)
			cancel()
			if err != nil {
				c.cancel()
				return
			}
		}
	}
}

func (c *wsClient) readLoop() {
	for {
		_, data, err := c.conn.Read(c.ctx)
		if err != nil {
			return
		}
		var env protocol.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			c.sendCtrlNonBlocking(protocol.ErrResponse("", "bad_json", "invalid envelope JSON"))
			continue
		}

		switch {
		case env.T == "req":
			c.dispatchRPC(env)
		case strings.HasPrefix(env.T, "pty."):
			c.dispatchPty(env, data)
		case env.T == "ping":
			c.sendCtrlNonBlocking(protocol.Envelope{T: "pong", ID: env.ID})
		default:
			if env.ID != "" {
				c.sendCtrlNonBlocking(protocol.ErrResponse(env.ID, "unsupported_frame", fmt.Sprintf("unsupported frame type: %s", env.T)))
			}
		}
	}
}

func (c *wsClient) dispatchRPC(env protocol.Envelope) {
	select {
	case c.rpcSem <- struct{}{}:
	case <-c.done:
		return
	case <-c.ctx.Done():
		return
	}

	c.rpcWG.Add(1)
	go func() {
		defer c.rpcWG.Done()
		defer func() { <-c.rpcSem }()
		c.handleRPC(env)
	}()
}

func (c *wsClient) handleRPC(env protocol.Envelope) {
	if env.Idem != "" {
		cached, finish := c.gw.idem.Begin(c.ctx, env.Idem)
		if cached != nil {
			cached.ID = env.ID
			c.sendCtrl(c.ctx, *cached)
			return
		}
		if c.ctx.Err() != nil {
			if finish != nil {
				finish(nil)
			}
			return
		}
		var toCache *protocol.Envelope
		defer func() {
			if finish != nil {
				finish(toCache)
			}
		}()

		resp := c.executeRPC(env)
		if resp.OK != nil && *resp.OK {
			respCopy := resp
			toCache = &respCopy
		}
		if finish != nil {
			finish(toCache)
		}
		c.sendCtrl(c.ctx, resp)
		return
	}

	resp := c.executeRPC(env)
	c.sendCtrl(c.ctx, resp)
}

func (c *wsClient) executeRPC(env protocol.Envelope) protocol.Envelope {
	g := c.gw
	ctx := c.ctx

	switch env.Method {
	case "relay.hello":
		info := g.pingHerdr(ctx)
		return protocol.OkResponse(env.ID, map[string]any{
			"relay_version":  protocol.RelayVersion,
			"protocol":       protocol.RelayProtocol,
			"herdr_version":  info.Version,
			"herdr_protocol": info.Protocol,
			"os":             runtime.GOOS,
			"home":           g.homeDir(),
			"latest_seq":     g.events.LatestSeq(),
		})

	case "relay.resume":
		var p struct {
			LastSeq uint64 `json:"last_seq"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		events, gap, latest := g.events.ReplaySince(p.LastSeq)
		if events == nil {
			events = []protocol.Envelope{}
		}
		return protocol.OkResponse(env.ID, map[string]any{
			"events":     events,
			"replayed":   len(events),
			"gap":        gap,
			"latest_seq": latest,
		})

	case "herdr.rpc":
		if g.herdr == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "herdr client not configured")
		}
		var p struct {
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
			Session string          `json:"session"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		if strings.TrimSpace(p.Method) == "" {
			return protocol.ErrResponse(env.ID, "bad_params", "missing herdr method")
		}
		raw, err := g.herdr.Call(ctx, p.Method, p.Params, p.Session)
		if err != nil {
			return herdrErrResponse(env.ID, err)
		}
		if len(raw) > 0 && json.Valid(raw) {
			return protocol.Envelope{T: "res", ID: env.ID, OK: protocol.BoolPtr(true), Result: raw}
		}
		return protocol.OkResponse(env.ID, nil)

	case "herdr.sessions":
		if g.herdr == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "herdr client not configured")
		}
		res, err := g.herdr.ListSessions(ctx)
		if err != nil {
			return herdrErrResponse(env.ID, err)
		}
		return protocol.OkResponse(env.ID, res)

	case "fs.stat":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Path string `json:"path"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		return wrapResult(env.ID, "fs_error", g.host.Stat, p.Path)

	case "fs.list":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Path string `json:"path"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		return wrapResult(env.ID, "fs_error", g.host.ListDir, p.Path)

	case "fs.read_chunk":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Path           string `json:"path"`
			Offset         *int64 `json:"offset"`
			OffsetBytes    *int64 `json:"offset_bytes"`
			MaxBytes       int    `json:"max_bytes"`
			Max            int    `json:"max"`
			Align          *bool  `json:"align"`
			AlignToNewline *bool  `json:"align_to_newline"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		var offset int64
		if p.Offset != nil {
			offset = *p.Offset
		} else if p.OffsetBytes != nil {
			offset = *p.OffsetBytes
		}
		var align bool
		if p.Align != nil {
			align = *p.Align
		} else if p.AlignToNewline != nil {
			align = *p.AlignToNewline
		}
		maxBytes := p.MaxBytes
		if maxBytes == 0 {
			maxBytes = p.Max
		}
		res, err := g.host.ReadChunk(p.Path, offset, maxBytes, align)
		if err != nil {
			return protocol.ErrResponse(env.ID, "fs_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "fs.read_binary":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Path     string `json:"path"`
			MaxBytes int    `json:"max_bytes"`
			Max      int    `json:"max"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		maxBytes := p.MaxBytes
		if maxBytes == 0 {
			maxBytes = p.Max
		}
		res, err := g.host.ReadBinary(p.Path, maxBytes)
		if err != nil {
			return protocol.ErrResponse(env.ID, "fs_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "fs.mkdir":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Path string `json:"path"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		return wrapResult(env.ID, "fs_error", g.host.Mkdir, p.Path)

	case "fs.watch":
		if g.watcher == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "transcript watcher not configured")
		}
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			PaneID string `json:"pane_id"`
			Path   string `json:"path"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		if p.PaneID == "" || p.Path == "" {
			return protocol.ErrResponse(env.ID, "bad_params", "pane_id and path are required")
		}
		resolved, err := g.host.ResolveAllowedPath(p.Path)
		if err != nil {
			return protocol.ErrResponse(env.ID, "forbidden", err.Error())
		}
		if errCode, err := g.watchPaneForClient(c, p.PaneID, resolved); err != nil {
			return protocol.ErrResponse(env.ID, errCode, err.Error())
		}
		return protocol.OkResponse(env.ID, map[string]any{
			"watching": true,
			"pane_id":  p.PaneID,
			"path":     resolved,
		})

	case "fs.unwatch":
		if g.watcher == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "transcript watcher not configured")
		}
		var p struct {
			PaneID string `json:"pane_id"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		if p.PaneID == "" {
			return protocol.ErrResponse(env.ID, "bad_params", "pane_id is required")
		}
		g.unwatchPaneForClient(c, p.PaneID)
		return protocol.OkResponse(env.ID, map[string]any{
			"unwatched": true,
			"pane_id":   p.PaneID,
		})

	case "workspace.files":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Cwd      string `json:"cwd"`
			MaxFiles int    `json:"max_files"`
			Max      int    `json:"max"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		maxFiles := p.MaxFiles
		if maxFiles == 0 {
			maxFiles = p.Max
		}
		res, err := g.host.ListWorkspaceFiles(ctx, p.Cwd, maxFiles)
		if err != nil {
			return protocol.ErrResponse(env.ID, "workspace_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "workspace.read_file":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Cwd     string `json:"cwd"`
			RelPath string `json:"rel_path"`
			Rel     string `json:"rel"`
			Path    string `json:"path"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		rel := firstNonEmpty(p.RelPath, p.Rel, p.Path)
		res, err := g.host.ReadWorkspaceFile(p.Cwd, rel)
		if err != nil {
			return protocol.ErrResponse(env.ID, "workspace_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "workspace.git_status":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Cwd string `json:"cwd"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		res, err := g.host.GitStatus(ctx, p.Cwd)
		if err != nil {
			return protocol.ErrResponse(env.ID, "git_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "workspace.git_diff":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Cwd      string `json:"cwd"`
			FilePath string `json:"file_path"`
			Path     string `json:"path"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		filePath := firstNonEmpty(p.FilePath, p.Path)
		res, err := g.host.GitDiff(ctx, p.Cwd, filePath)
		if err != nil {
			return protocol.ErrResponse(env.ID, "git_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "workspace.index_projects":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Roots    []string `json:"roots"`
			MaxDepth int      `json:"max_depth"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		res, err := g.host.IndexProjects(ctx, p.Roots, p.MaxDepth)
		if err != nil {
			return protocol.ErrResponse(env.ID, "workspace_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "workspace.probe_icons":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Cwds []string `json:"cwds"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		res, err := g.host.ProbeWorkspaceIcons(p.Cwds)
		if err != nil {
			return protocol.ErrResponse(env.ID, "workspace_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "sqlite.query":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			DBPath string `json:"db_path"`
			Path   string `json:"path"`
			SQL    string `json:"sql"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		dbPath := firstNonEmpty(p.DBPath, p.Path)
		res, err := g.host.SqliteQuery(ctx, dbPath, p.SQL)
		if err != nil {
			return protocol.ErrResponse(env.ID, "sqlite_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	case "host.exec_ro":
		if g.host == nil {
			return protocol.ErrResponse(env.ID, "unavailable", "host service not configured")
		}
		var p struct {
			Cmd       string `json:"cmd"`
			TimeoutMs int    `json:"timeout_ms"`
		}
		if err := decodeParams(env.Params, &p); err != nil {
			return protocol.ErrResponse(env.ID, "bad_params", err.Error())
		}
		res, err := g.host.ExecReadOnlyAllowlisted(ctx, p.Cmd, p.TimeoutMs)
		if err != nil {
			return protocol.ErrResponse(env.ID, "exec_error", err.Error())
		}
		return protocol.OkResponse(env.ID, res)

	default:
		return protocol.ErrResponse(env.ID, "method_not_found", fmt.Sprintf("unknown method: %s", env.Method))
	}
}

func (c *wsClient) dispatchPty(env protocol.Envelope, rawFrame []byte) {
	if c.gw.pty == nil {
		c.sendPtyError(env, "unavailable", "pty manager not configured")
		return
	}

	switch env.T {
	case "pty.open":
		if env.SID == "" || env.PaneID == "" {
			c.sendPtyError(env, "bad_params", "sid and pane_id are required")
			return
		}
		session := extractPtySession(rawFrame, env.Params)
		select {
		case c.ptySem <- struct{}{}:
		case <-c.done:
			return
		case <-c.ctx.Done():
			return
		default:
			c.sendPtyError(env, "busy", "too many concurrent pty operations")
			return
		}

		c.rpcWG.Add(1)
		go func(req protocol.Envelope, herdrSession string) {
			defer c.rpcWG.Done()
			defer func() { <-c.ptySem }()

			opMu := c.getPtyOpLock(req.SID)
			opMu.Lock()
			defer opMu.Unlock()

			if c.ctx.Err() != nil {
				return
			}

			clientSID := req.SID
			internalSID := c.internalPtySID(clientSID)
			gen := c.trackPty(clientSID)

			onFrame := func(frame protocol.Envelope) {
				out := frame
				out.SID = clientSID
				if out.PaneID == "" {
					out.PaneID = req.PaneID
				}
				if out.T == "pty.status" && out.Live != nil && !*out.Live {
					c.untrackPtyGen(clientSID, gen)
					c.sendStreamOrdered(out)
					return
				}
				if isPtyStreamFrame(out.T) {
					c.sendStream(out)
				} else {
					c.sendCtrlNonBlocking(out)
				}
			}

			var err error
			if opener, ok := c.gw.pty.(PtySessionOpener); ok && herdrSession != "" {
				err = opener.OpenWithSession(c.ctx, internalSID, req.PaneID, req.Cols, req.Rows, req.Takeover, herdrSession, onFrame)
			} else {
				err = c.gw.pty.Open(c.ctx, internalSID, req.PaneID, req.Cols, req.Rows, req.Takeover, onFrame)
			}
			if err != nil {
				c.untrackPtyGen(clientSID, gen)
				c.sendPtyError(req, "pty_open_error", err.Error())
				return
			}
			if req.ID != "" {
				c.sendCtrlNonBlocking(protocol.OkResponse(req.ID, map[string]any{
					"sid":     clientSID,
					"pane_id": req.PaneID,
					"live":    true,
				}))
			}
		}(env, session)

	case "pty.in":
		if env.SID == "" {
			c.sendPtyError(env, "bad_params", "sid is required")
			return
		}
		data := env.Data
		if strings.EqualFold(env.Enc, "base64") || strings.EqualFold(env.Enc, "b64") {
			decoded, err := base64.StdEncoding.DecodeString(env.Data)
			if err != nil {
				c.sendPtyError(env, "bad_params", "invalid base64 pty.in data")
				return
			}
			data = string(decoded)
		}
		if err := c.gw.pty.SendInput(c.internalPtySID(env.SID), data); err != nil {
			c.sendPtyError(env, "pty_in_error", err.Error())
			return
		}
		if env.ID != "" {
			c.sendCtrlNonBlocking(protocol.OkResponse(env.ID, map[string]any{"sid": env.SID}))
		}

	case "pty.keys":
		if env.SID == "" {
			c.sendPtyError(env, "bad_params", "sid is required")
			return
		}
		if err := c.gw.pty.SendKeys(c.internalPtySID(env.SID), env.Keys); err != nil {
			c.sendPtyError(env, "pty_keys_error", err.Error())
			return
		}
		if env.ID != "" {
			c.sendCtrlNonBlocking(protocol.OkResponse(env.ID, map[string]any{"sid": env.SID}))
		}

	case "pty.resize":
		if env.SID == "" {
			c.sendPtyError(env, "bad_params", "sid is required")
			return
		}
		if err := c.gw.pty.Resize(c.internalPtySID(env.SID), env.Cols, env.Rows); err != nil {
			c.sendPtyError(env, "pty_resize_error", err.Error())
			return
		}
		if env.ID != "" {
			c.sendCtrlNonBlocking(protocol.OkResponse(env.ID, map[string]any{
				"sid":  env.SID,
				"cols": env.Cols,
				"rows": env.Rows,
			}))
		}

	case "pty.scroll":
		if env.SID == "" {
			c.sendPtyError(env, "bad_params", "sid is required")
			return
		}
		if err := c.gw.pty.Scroll(c.internalPtySID(env.SID), env.Dir, env.Lines); err != nil {
			c.sendPtyError(env, "pty_scroll_error", err.Error())
			return
		}
		if env.ID != "" {
			c.sendCtrlNonBlocking(protocol.OkResponse(env.ID, map[string]any{"sid": env.SID}))
		}

	case "pty.close":
		if env.SID == "" {
			c.sendPtyError(env, "bad_params", "sid is required")
			return
		}
		select {
		case c.ptySem <- struct{}{}:
		case <-c.done:
			return
		case <-c.ctx.Done():
			return
		default:
			c.sendPtyError(env, "busy", "too many concurrent pty operations")
			return
		}

		c.rpcWG.Add(1)
		go func(req protocol.Envelope) {
			defer c.rpcWG.Done()
			defer func() { <-c.ptySem }()

			opMu := c.getPtyOpLock(req.SID)
			opMu.Lock()
			defer opMu.Unlock()

			c.gw.pty.Close(c.internalPtySID(req.SID))
			c.untrackPty(req.SID)
			if req.ID != "" {
				c.sendCtrlNonBlocking(protocol.OkResponse(req.ID, map[string]any{
					"sid":  req.SID,
					"live": false,
				}))
			}
		}(env)

	default:
		c.sendPtyError(env, "unsupported_pty_frame", fmt.Sprintf("unknown pty frame: %s", env.T))
	}
}

func extractPtySession(rawFrame []byte, rawParams json.RawMessage) string {
	var top struct {
		Session string `json:"session"`
	}
	if len(rawFrame) > 0 && json.Unmarshal(rawFrame, &top) == nil {
		if s := strings.TrimSpace(top.Session); s != "" {
			return s
		}
	}
	if len(rawParams) > 0 && json.Unmarshal(rawParams, &top) == nil {
		if s := strings.TrimSpace(top.Session); s != "" {
			return s
		}
	}
	return ""
}

func herdrErrResponse(id string, err error) protocol.Envelope {
	var ce codedError
	if errors.As(err, &ce) {
		code := strings.TrimSpace(ce.ErrorCode())
		if code == "" {
			code = "herdr_error"
		}
		msg := strings.TrimSpace(ce.ErrorMessage())
		if msg == "" {
			msg = err.Error()
		}
		return protocol.ErrResponse(id, code, msg)
	}
	return protocol.ErrResponse(id, "herdr_error", err.Error())
}

func isPaneClosedKind(kind string) bool {
	k := strings.ToLower(strings.TrimSpace(kind))
	return k == "pane.closed" || k == "pane_closed"
}

func extractClosedPaneID(eventKind string, rawParams json.RawMessage) string {
	directClosed := isPaneClosedKind(eventKind)
	if !directClosed && !strings.EqualFold(strings.TrimSpace(eventKind), "herdr.event") {
		return ""
	}
	if len(rawParams) == 0 {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(rawParams, &m); err != nil || m == nil {
		return ""
	}
	if directClosed {
		return extractPaneIDFromMap(m)
	}
	// herdr.event wrapper: inspect inner "event" map or top-level kind/type/event.
	if inner, ok := m["event"].(map[string]any); ok {
		if isPaneClosedMap(inner) {
			if pid := extractPaneIDFromMap(inner); pid != "" {
				return pid
			}
		}
	}
	if isPaneClosedMap(m) {
		return extractPaneIDFromMap(m)
	}
	return ""
}

func isPaneClosedMap(m map[string]any) bool {
	for _, k := range []string{"kind", "type", "event"} {
		if s, ok := m[k].(string); ok && isPaneClosedKind(s) {
			return true
		}
	}
	return false
}

func extractPaneIDFromMap(m map[string]any) string {
	for _, k := range []string{"pane_id", "paneId"} {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	for _, nestedKey := range []string{"event", "data", "payload"} {
		if sub, ok := m[nestedKey].(map[string]any); ok {
			if pid := extractPaneIDFromMap(sub); pid != "" {
				return pid
			}
		}
	}
	return ""
}

func (c *wsClient) sendPtyError(env protocol.Envelope, code, msg string) {
	if env.ID != "" {
		c.sendCtrlNonBlocking(protocol.ErrResponse(env.ID, code, msg))
		return
	}
	c.sendCtrlNonBlocking(protocol.Envelope{
		T:      "pty.status",
		SID:    env.SID,
		PaneID: env.PaneID,
		Live:   protocol.BoolPtr(false),
		Code:   code,
		Reason: msg,
		Error:  msg,
	})
}

func isPtyStreamFrame(frameType string) bool {
	switch frameType {
	case "pty.out", "pty.frame", "pty.data", "pty.screen":
		return true
	default:
		return false
	}
}

func decodeParams(raw json.RawMessage, dst any) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return errors.New("invalid params JSON: " + err.Error())
	}
	return nil
}

func wrapResult(id, errCode string, fn func(string) (any, error), arg string) protocol.Envelope {
	res, err := fn(arg)
	if err != nil {
		return protocol.ErrResponse(id, errCode, err.Error())
	}
	return protocol.OkResponse(id, res)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
