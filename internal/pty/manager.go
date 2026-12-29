package pty

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/mollystudio/herdr-molly-relay/internal/protocol"
)

const (
	defaultCols      = 80
	defaultRows      = 24
	scannerInitBytes = 64 * 1024
	scannerMaxBytes  = 4 * 1024 * 1024 // 4 MiB max JSON frame size
	maxStderrBytes   = 4 * 1024
)

var (
	ErrSessionNotFound = errors.New("pty session not found")
	ErrSessionClosed   = errors.New("pty session closed")
)

// FrameCallback receives normalized PTY status and terminal frame envelopes.
type FrameCallback func(env protocol.Envelope)

// OpenOptions configures a `herdr terminal session` subprocess.
type OpenOptions struct {
	SID      string `json:"sid"`
	PaneID   string `json:"pane_id"`
	Cols     int    `json:"cols"`
	Rows     int    `json:"rows"`
	Takeover bool   `json:"takeover"`
	Session  string `json:"session,omitempty"`
}

// Manager owns active `herdr terminal session` subprocesses keyed by sid.
type Manager struct {
	herdrBin string

	mu       sync.Mutex
	sessions map[string]*session
}

type session struct {
	sid     string
	paneID  string
	onFrame FrameCallback

	cmd       *exec.Cmd
	cancel    context.CancelFunc
	stdin     io.WriteCloser
	stdinMu   sync.Mutex
	stdinDone bool

	killOnce   sync.Once
	reasonMu   sync.Mutex
	stopReason string

	reaped chan struct{} // closed right after stdout EOF + cmd.Wait()
	done   chan struct{} // closed after final pty.status(live=false) is emitted
}

type herdrFrame struct {
	Type     string `json:"type"`
	Encoding string `json:"encoding"`
	Bytes    string `json:"bytes"`
	Full     *bool  `json:"full"`
}

type herdrInputCmd struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type herdrKeysCmd struct {
	Type string   `json:"type"`
	Keys []string `json:"keys"`
}

type herdrResizeCmd struct {
	Type string `json:"type"`
	Cols int    `json:"cols"`
	Rows int    `json:"rows"`
}

type herdrScrollCmd struct {
	Type      string `json:"type"`
	Direction string `json:"direction"`
	Lines     int    `json:"lines"`
}

// boundedBuffer retains up to limit bytes written to it so stderr never blocks.
type boundedBuffer struct {
	mu    sync.Mutex
	limit int
	buf   bytes.Buffer
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) <= rem {
			_, _ = b.buf.Write(p)
		} else {
			_, _ = b.buf.Write(p[:rem])
		}
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.buf.String())
}

// NewManager creates a PTY stream manager backed by the given herdr binary path.
func NewManager(herdrBin string) *Manager {
	if strings.TrimSpace(herdrBin) == "" {
		herdrBin = "herdr"
	}
	return &Manager{
		herdrBin: herdrBin,
		sessions: make(map[string]*session),
	}
}

// Open launches a `herdr terminal session` for paneID under sid.
// If sid already exists, the existing session is cleanly closed first.
func (m *Manager) Open(ctx context.Context, sid, paneID string, cols, rows int, takeover bool, onFrame FrameCallback) error {
	return m.OpenWithOptions(ctx, OpenOptions{
		SID:      sid,
		PaneID:   paneID,
		Cols:     cols,
		Rows:     rows,
		Takeover: takeover,
	}, onFrame)
}

// OpenWithSession launches a `herdr terminal session` for paneID under sid,
// targeting the given herdr session when non-empty and not "default".
func (m *Manager) OpenWithSession(ctx context.Context, sid, paneID string, cols, rows int, takeover bool, session string, onFrame FrameCallback) error {
	return m.OpenWithOptions(ctx, OpenOptions{
		SID:      sid,
		PaneID:   paneID,
		Cols:     cols,
		Rows:     rows,
		Takeover: takeover,
		Session:  session,
	}, onFrame)
}

// OpenWithOptions launches a `herdr terminal session` configured by opts.
// If opts.SID already exists, the existing session is cleanly closed first.
func (m *Manager) OpenWithOptions(ctx context.Context, opts OpenOptions, onFrame FrameCallback) error {
	sid := opts.SID
	paneID := opts.PaneID
	cols := opts.Cols
	rows := opts.Rows
	takeover := opts.Takeover
	sessionName := strings.TrimSpace(opts.Session)

	if strings.TrimSpace(sid) == "" {
		return errors.New("pty sid must not be empty")
	}
	if strings.TrimSpace(paneID) == "" {
		return errors.New("pty pane_id must not be empty")
	}
	if sessionName != "" && sessionName != "default" {
		if strings.ContainsAny(sessionName, `/\`) || sessionName == "." || sessionName == ".." || strings.HasPrefix(sessionName, "-") {
			return fmt.Errorf("invalid pty session name: %q", sessionName)
		}
	}
	if cols <= 0 {
		cols = defaultCols
	}
	if rows <= 0 {
		rows = defaultRows
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Guard against duplicate sid: close any previous session cleanly before starting the new one.
	m.Close(sid)

	var args []string
	if sessionName != "" && sessionName != "default" {
		args = append(args, "--session", sessionName)
	}
	if takeover {
		// CRITICAL: <paneID> MUST come BEFORE --takeover for herdr 0.9.5 CLI parsing.
		args = append(args,
			"terminal", "session", "control", paneID,
			"--takeover",
			"--cols", strconv.Itoa(cols),
			"--rows", strconv.Itoa(rows),
		)
	} else {
		args = append(args,
			"terminal", "session", "observe", paneID,
			"--cols", strconv.Itoa(cols),
			"--rows", strconv.Itoa(rows),
		)
	}

	sessCtx, cancel := context.WithCancel(ctx)
	cmd := exec.Command(m.herdrBin, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return fmt.Errorf("create stdout pipe: %w", err)
	}
	stderrBuf := &boundedBuffer{limit: maxStderrBytes}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		cancel()
		return fmt.Errorf("start herdr terminal session: %w", err)
	}

	sess := &session{
		sid:     sid,
		paneID:  paneID,
		onFrame: onFrame,
		cmd:     cmd,
		cancel:  cancel,
		stdin:   stdinPipe,
		reaped:  make(chan struct{}),
		done:    make(chan struct{}),
	}

	// Register session; handle rare concurrent Open with the same sid.
	m.mu.Lock()
	old := m.sessions[sid]
	m.sessions[sid] = sess
	m.mu.Unlock()
	if old != nil {
		old.stop("replaced")
		<-old.done
	}

	// Emit initial connected status before starting stdout streaming so ordering is deterministic.
	if onFrame != nil {
		onFrame(protocol.Envelope{
			T:      "pty.status",
			SID:    sid,
			PaneID: paneID,
			Live:   protocol.BoolPtr(true),
			Reason: "connected",
		})
	}

	// Watch context cancellation to guarantee subprocess group termination.
	go func() {
		select {
		case <-sessCtx.Done():
			sess.stop("context_canceled")
		case <-sess.reaped:
		}
	}()

	// Stream stdout frames, reap process, clean up registry, and emit live=false on exit.
	go m.runSession(sess, stdoutPipe, stderrBuf)

	return nil
}

func (m *Manager) runSession(sess *session, stdout io.ReadCloser, stderrBuf *boundedBuffer) {
	defer close(sess.done)

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, scannerInitBytes), scannerMaxBytes)

	seenFrame := false
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var frame herdrFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			continue
		}
		if frame.Type != "terminal.frame" {
			continue
		}

		isFull := false
		if frame.Full != nil {
			isFull = *frame.Full
		} else if !seenFrame {
			isFull = true
		}
		seenFrame = true

		if sess.onFrame != nil {
			sess.onFrame(protocol.Envelope{
				T:      "pty.frame",
				SID:    sess.sid,
				PaneID: sess.paneID,
				Full:   protocol.BoolPtr(isFull),
				Enc:    "ansi_b64",
				Data:   frame.Bytes,
			})
		}
	}
	scanErr := scanner.Err()

	// Ensure stdin is closed and process is reaped.
	sess.closeStdin()
	waitErr := sess.cmd.Wait()
	sess.cancel()
	close(sess.reaped)

	// Remove from registry only if this session is still the active entry for sid.
	m.mu.Lock()
	if m.sessions[sess.sid] == sess {
		delete(m.sessions, sess.sid)
	}
	m.mu.Unlock()

	reason := sess.getStopReason()
	if reason == "" {
		switch {
		case waitErr != nil:
			if msg := stderrBuf.String(); msg != "" {
				reason = fmt.Sprintf("exited: %v (%s)", waitErr, msg)
			} else {
				reason = fmt.Sprintf("exited: %v", waitErr)
			}
		case scanErr != nil:
			reason = fmt.Sprintf("scan_error: %v", scanErr)
		default:
			reason = "exited"
		}
	}

	if sess.onFrame != nil {
		sess.onFrame(protocol.Envelope{
			T:      "pty.status",
			SID:    sess.sid,
			PaneID: sess.paneID,
			Live:   protocol.BoolPtr(false),
			Reason: reason,
		})
	}
}

func (s *session) setStopReason(reason string) {
	s.reasonMu.Lock()
	if s.stopReason == "" {
		s.stopReason = reason
	}
	s.reasonMu.Unlock()
}

func (s *session) getStopReason() string {
	s.reasonMu.Lock()
	defer s.reasonMu.Unlock()
	return s.stopReason
}

func (s *session) closeStdin() {
	s.stdinMu.Lock()
	defer s.stdinMu.Unlock()
	if !s.stdinDone {
		s.stdinDone = true
		if s.stdin != nil {
			_ = s.stdin.Close()
		}
	}
}

func (s *session) writeJSONLine(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')

	s.stdinMu.Lock()
	defer s.stdinMu.Unlock()
	if s.stdinDone || s.stdin == nil {
		return ErrSessionClosed
	}
	_, err = s.stdin.Write(payload)
	return err
}

func (s *session) stop(reason string) {
	s.setStopReason(reason)
	s.killOnce.Do(func() {
		s.closeStdin()
		if s.cmd != nil && s.cmd.Process != nil {
			pid := s.cmd.Process.Pid
			if pid > 0 {
				// Kill entire process group to prevent orphan grandchild processes.
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
			_ = s.cmd.Process.Kill()
		}
		if s.cancel != nil {
			s.cancel()
		}
	})
}

func (m *Manager) getSession(sid string) (*session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sess, ok := m.sessions[sid]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sid)
	}
	return sess, nil
}

// SendInput sends raw terminal text input to the session.
func (m *Manager) SendInput(sid, data string) error {
	sess, err := m.getSession(sid)
	if err != nil {
		return err
	}
	return sess.writeJSONLine(herdrInputCmd{
		Type: "terminal.input",
		Text: data,
	})
}

// SendKeys sends key sequences to the session.
func (m *Manager) SendKeys(sid string, keys []string) error {
	sess, err := m.getSession(sid)
	if err != nil {
		return err
	}
	if keys == nil {
		keys = []string{}
	}
	return sess.writeJSONLine(herdrKeysCmd{
		Type: "terminal.keys",
		Keys: keys,
	})
}

// Resize updates the PTY viewport dimensions for the session.
func (m *Manager) Resize(sid string, cols, rows int) error {
	if cols <= 0 || rows <= 0 {
		return fmt.Errorf("invalid resize dimensions: %dx%d", cols, rows)
	}
	sess, err := m.getSession(sid)
	if err != nil {
		return err
	}
	return sess.writeJSONLine(herdrResizeCmd{
		Type: "terminal.resize",
		Cols: cols,
		Rows: rows,
	})
}

// Scroll scrolls the terminal viewport in the given direction by lines.
func (m *Manager) Scroll(sid, dir string, lines int) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("scroll direction must not be empty")
	}
	if lines <= 0 {
		return fmt.Errorf("scroll lines must be positive: %d", lines)
	}
	sess, err := m.getSession(sid)
	if err != nil {
		return err
	}
	return sess.writeJSONLine(herdrScrollCmd{
		Type:      "terminal.scroll",
		Direction: dir,
		Lines:     lines,
	})
}

// Close terminates the session for sid and waits for the subprocess to be reaped.
func (m *Manager) Close(sid string) {
	m.mu.Lock()
	sess, ok := m.sessions[sid]
	if ok {
		delete(m.sessions, sid)
	}
	m.mu.Unlock()

	if !ok {
		return
	}
	sess.stop("closed")
	<-sess.done
}

// CloseAll terminates all active PTY sessions and waits for all subprocesses to be reaped.
func (m *Manager) CloseAll() {
	m.mu.Lock()
	sessions := make([]*session, 0, len(m.sessions))
	for sid, sess := range m.sessions {
		sessions = append(sessions, sess)
		delete(m.sessions, sid)
	}
	m.mu.Unlock()

	for _, sess := range sessions {
		sess.stop("closed")
	}
	for _, sess := range sessions {
		<-sess.done
	}
}
