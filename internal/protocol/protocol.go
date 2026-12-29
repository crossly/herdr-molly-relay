package protocol

import (
	"container/list"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"
)

const (
	RelayVersion  = "2026.12.29.1"
	RelayProtocol = 1
	ClientHeader  = "X-Herdr-Client"
)

// Envelope is the unified full-duplex WebSocket frame for herdr-molly-relay v1.
type Envelope struct {
	T      string          `json:"t"`
	ID     string          `json:"id,omitempty"`
	Method string          `json:"m,omitempty"`
	Idem   string          `json:"idem,omitempty"`
	Params json.RawMessage `json:"p,omitempty"`
	OK     *bool           `json:"ok,omitempty"`
	Result json.RawMessage `json:"r,omitempty"`
	Error  string          `json:"err,omitempty"`
	Code   string          `json:"code,omitempty"`
	Seq    uint64          `json:"seq,omitempty"`
	Event  string          `json:"e,omitempty"`

	// PTY stream fields (t = "pty.*")
	SID      string   `json:"sid,omitempty"`
	PaneID   string   `json:"pane_id,omitempty"`
	Full     *bool    `json:"full,omitempty"`
	Enc      string   `json:"enc,omitempty"`
	Data     string   `json:"data,omitempty"`
	Keys     []string `json:"keys,omitempty"`
	Cols     int      `json:"cols,omitempty"`
	Rows     int      `json:"rows,omitempty"`
	Takeover bool     `json:"takeover,omitempty"`
	Dir      string   `json:"dir,omitempty"`
	Lines    int      `json:"lines,omitempty"`
	Live     *bool    `json:"live,omitempty"`
	Reason   string   `json:"reason,omitempty"`
}

func BoolPtr(v bool) *bool { return &v }

func OkResponse(id string, result any) Envelope {
	var raw json.RawMessage
	if result != nil {
		if b, err := json.Marshal(result); err == nil {
			raw = b
		}
	}
	return Envelope{T: "res", ID: id, OK: BoolPtr(true), Result: raw}
}

func ErrResponse(id, code, msg string) Envelope {
	return Envelope{T: "res", ID: id, OK: BoolPtr(false), Code: code, Error: msg}
}

func EventFrame(seq uint64, eventKind string, payload any) Envelope {
	var raw json.RawMessage
	if payload != nil {
		if b, err := json.Marshal(payload); err == nil {
			raw = b
		}
	}
	return Envelope{T: "evt", Seq: seq, Event: eventKind, Params: raw}
}

func GenerateToken(numBytes int) (string, error) {
	if numBytes < 16 {
		numBytes = 32
	}
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

const defaultIdemMaxEntries = 512

// IdempotencyCache deduplicates mutating RPC calls (e.g. pane.send_reply / tab.create) across reconnects.
// It enforces a hard capacity cap with O(1) oldest-entry eviction and in-flight singleflight deduplication.
type IdempotencyCache struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxEntries int
	entries    map[string]*list.Element
	order      *list.List // front = oldest, back = newest
	inflight   map[string]*idemInflight
}

type idemEntry struct {
	key       string
	resp      Envelope
	expiresAt time.Time
}

type idemInflight struct {
	done chan struct{}
	resp *Envelope
}

func noopFinish(*Envelope) {}

func NewIdempotencyCache(ttl time.Duration) *IdempotencyCache {
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	return &IdempotencyCache{
		ttl:        ttl,
		maxEntries: defaultIdemMaxEntries,
		entries:    make(map[string]*list.Element, 64),
		order:      list.New(),
		inflight:   make(map[string]*idemInflight),
	}
}

func (c *IdempotencyCache) ensureInitLocked() {
	if c.ttl <= 0 {
		c.ttl = 60 * time.Second
	}
	if c.maxEntries <= 0 {
		c.maxEntries = defaultIdemMaxEntries
	}
	if c.entries == nil {
		c.entries = make(map[string]*list.Element, 64)
	}
	if c.order == nil {
		c.order = list.New()
	}
	if c.inflight == nil {
		c.inflight = make(map[string]*idemInflight)
	}
}

func cloneEnvelope(e Envelope) *Envelope {
	cp := e
	if e.OK != nil {
		v := *e.OK
		cp.OK = &v
	}
	if e.Full != nil {
		v := *e.Full
		cp.Full = &v
	}
	if e.Live != nil {
		v := *e.Live
		cp.Live = &v
	}
	if e.Params != nil {
		cp.Params = append(json.RawMessage(nil), e.Params...)
	}
	if e.Result != nil {
		cp.Result = append(json.RawMessage(nil), e.Result...)
	}
	if e.Keys != nil {
		cp.Keys = append([]string(nil), e.Keys...)
	}
	return &cp
}

func (c *IdempotencyCache) getLocked(key string, now time.Time) (*idemEntry, bool) {
	elem, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	ent := elem.Value.(*idemEntry)
	if now.After(ent.expiresAt) {
		c.order.Remove(elem)
		delete(c.entries, key)
		return nil, false
	}
	return ent, true
}

func (c *IdempotencyCache) putLocked(key string, resp Envelope, now time.Time) {
	// Amortized O(1) expiry sweep from the oldest end of the FIFO list.
	for front := c.order.Front(); front != nil; {
		ent := front.Value.(*idemEntry)
		if !now.After(ent.expiresAt) {
			break
		}
		next := front.Next()
		c.order.Remove(front)
		delete(c.entries, ent.key)
		front = next
	}

	cloned := *cloneEnvelope(resp)
	if elem, ok := c.entries[key]; ok {
		ent := elem.Value.(*idemEntry)
		ent.resp = cloned
		ent.expiresAt = now.Add(c.ttl)
		c.order.MoveToBack(elem)
		return
	}

	// Enforce hard capacity cap by evicting oldest entries even if unexpired.
	for len(c.entries) >= c.maxEntries {
		oldest := c.order.Front()
		if oldest == nil {
			break
		}
		c.order.Remove(oldest)
		delete(c.entries, oldest.Value.(*idemEntry).key)
	}

	ent := &idemEntry{
		key:       key,
		resp:      cloned,
		expiresAt: now.Add(c.ttl),
	}
	elem := c.order.PushBack(ent)
	c.entries[key] = elem
}

func (c *IdempotencyCache) Get(key string) (Envelope, bool) {
	if key == "" {
		return Envelope{}, false
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureInitLocked()
	ent, ok := c.getLocked(key, now)
	if !ok {
		return Envelope{}, false
	}
	return *cloneEnvelope(ent.resp), true
}

func (c *IdempotencyCache) Put(key string, resp Envelope) {
	if key == "" {
		return
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureInitLocked()
	c.putLocked(key, resp, now)
}

// Set stores a completed response for key, equivalent to Put.
func (c *IdempotencyCache) Set(key string, resp Envelope) {
	c.Put(key, resp)
}

// Begin coordinates singleflight deduplication for an idempotency key:
//   - If key == "", returns (nil, noop).
//   - If a non-expired cached response exists, returns (cached, nil).
//   - If another goroutine is currently executing key, waits for it (or ctx.Done())
//     and returns its resulting cached response.
//   - Otherwise registers an in-flight slot and returns (nil, finish). Calling finish(resp)
//     stores resp (if non-nil) and wakes all waiters; finish is safe to call multiple times
//     or with nil on error/panic.
func (c *IdempotencyCache) Begin(ctx context.Context, key string) (cached *Envelope, finish func(resp *Envelope)) {
	if key == "" {
		return nil, noopFinish
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		now := time.Now()
		c.mu.Lock()
		c.ensureInitLocked()

		if ent, ok := c.getLocked(key, now); ok {
			c.mu.Unlock()
			return cloneEnvelope(ent.resp), nil
		}

		if call, ok := c.inflight[key]; ok {
			c.mu.Unlock()
			select {
			case <-call.done:
				if call.resp != nil {
					return cloneEnvelope(*call.resp), nil
				}
				if ctx.Err() != nil {
					return nil, noopFinish
				}
				continue
			case <-ctx.Done():
				return nil, noopFinish
			}
		}

		if ctx.Err() != nil {
			c.mu.Unlock()
			return nil, noopFinish
		}

		call := &idemInflight{done: make(chan struct{})}
		c.inflight[key] = call
		c.mu.Unlock()

		var once sync.Once
		return nil, func(resp *Envelope) {
			once.Do(func() {
				c.mu.Lock()
				c.ensureInitLocked()
				if resp != nil {
					cloned := cloneEnvelope(*resp)
					call.resp = cloned
					c.putLocked(key, *cloned, time.Now())
				}
				if c.inflight[key] == call {
					delete(c.inflight, key)
				}
				c.mu.Unlock()
				close(call.done)
			})
		}
	}
}

// EventRing stores the most recent N ordered event frames for fast last_seq replay after reconnect.
type EventRing struct {
	mu       sync.RWMutex
	cap      int
	seq      uint64
	buf      []Envelope
	head     int
	count    int
}

func NewEventRing(capacity int) *EventRing {
	if capacity <= 0 {
		capacity = 512
	}
	return &EventRing{
		cap: capacity,
		buf: make([]Envelope, capacity),
	}
}

func (r *EventRing) Append(eventKind string, payload any) Envelope {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	env := EventFrame(r.seq, eventKind, payload)
	idx := (r.head + r.count) % r.cap
	if r.count == r.cap {
		r.buf[r.head] = env
		r.head = (r.head + 1) % r.cap
	} else {
		r.buf[idx] = env
		r.count++
	}
	return env
}

func (r *EventRing) LatestSeq() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.seq
}

// ReplaySince returns all buffered events with seq > lastSeq. gap=true if events were evicted.
func (r *EventRing) ReplaySince(lastSeq uint64) (events []Envelope, gap bool, latest uint64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	latest = r.seq
	if lastSeq >= latest {
		return nil, false, latest
	}
	if r.count == 0 {
		return nil, true, latest
	}
	oldest := r.buf[r.head].Seq
	if lastSeq+1 < oldest {
		gap = true
	}
	events = make([]Envelope, 0, r.count)
	for i := 0; i < r.count; i++ {
		env := r.buf[(r.head+i)%r.cap]
		if env.Seq > lastSeq {
			events = append(events, env)
		}
	}
	return events, gap, latest
}
