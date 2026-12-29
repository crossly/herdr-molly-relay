package protocol

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"
)

const (
	RelayVersion  = "0.1.0"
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

// IdempotencyCache deduplicates mutating RPC calls (e.g. pane.send_reply / tab.create) across reconnects.
type IdempotencyCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]idemEntry
}

type idemEntry struct {
	resp      Envelope
	expiresAt time.Time
}

func NewIdempotencyCache(ttl time.Duration) *IdempotencyCache {
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	return &IdempotencyCache{
		ttl:     ttl,
		entries: make(map[string]idemEntry, 64),
	}
}

func (c *IdempotencyCache) Get(key string) (Envelope, bool) {
	if key == "" {
		return Envelope{}, false
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.entries[key]
	if !ok {
		return Envelope{}, false
	}
	if now.After(ent.expiresAt) {
		delete(c.entries, key)
		return Envelope{}, false
	}
	return ent.resp, true
}

func (c *IdempotencyCache) Put(key string, resp Envelope) {
	if key == "" {
		return
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= 512 {
		for k, v := range c.entries {
			if now.After(v.expiresAt) {
				delete(c.entries, k)
			}
		}
	}
	c.entries[key] = idemEntry{resp: resp, expiresAt: now.Add(c.ttl)}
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
