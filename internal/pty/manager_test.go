package pty

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/mollystudio/herdr-molly-relay/internal/protocol"
)

func writeMockHerdr(t *testing.T, scriptBody string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mock-herdr")
	content := "#!/bin/sh\nset -eu\n" + scriptBody
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatalf("write mock herdr: %v", err)
	}
	return path
}

func waitForPIDDead(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("process %d still alive after %v", pid, timeout)
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestOpenArgsOrderTakeoverAndObserve(t *testing.T) {
	dir := t.TempDir()
	argsControlFile := filepath.Join(dir, "control.args")
	argsObserveFile := filepath.Join(dir, "observe.args")

	mockBin := writeMockHerdr(t, `
out_file="$MOCK_ARGS_FILE"
printf '%s\n' "$@" > "$out_file"
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"aGVsbG8="}\n'
`)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	// Test takeover=true -> control <paneID> --takeover --cols ... --rows ...
	t.Setenv("MOCK_ARGS_FILE", argsControlFile)
	var mu sync.Mutex
	var got []protocol.Envelope
	if err := mgr.Open(context.Background(), "s-ctrl", "pane-42", 120, 40, true, func(env protocol.Envelope) {
		mu.Lock()
		got = append(got, env)
		mu.Unlock()
	}); err != nil {
		t.Fatalf("Open control failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "control session exit", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) >= 3 && got[len(got)-1].T == "pty.status" && got[len(got)-1].Live != nil && !*got[len(got)-1].Live
	})

	rawArgs, err := os.ReadFile(argsControlFile)
	if err != nil {
		t.Fatalf("read control args: %v", err)
	}
	wantControl := []string{"terminal", "session", "control", "pane-42", "--takeover", "--cols", "120", "--rows", "40"}
	gotControl := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	if strings.Join(gotControl, "|") != strings.Join(wantControl, "|") {
		t.Fatalf("control args mismatch:\ngot:  %v\nwant: %v", gotControl, wantControl)
	}

	// Test takeover=false -> observe <paneID> --cols ... --rows ...
	t.Setenv("MOCK_ARGS_FILE", argsObserveFile)
	mu.Lock()
	got = nil
	mu.Unlock()

	if err := mgr.Open(context.Background(), "s-obs", "pane-7", 80, 24, false, func(env protocol.Envelope) {
		mu.Lock()
		got = append(got, env)
		mu.Unlock()
	}); err != nil {
		t.Fatalf("Open observe failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "observe session exit", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) >= 3 && got[len(got)-1].T == "pty.status" && got[len(got)-1].Live != nil && !*got[len(got)-1].Live
	})

	rawArgs, err = os.ReadFile(argsObserveFile)
	if err != nil {
		t.Fatalf("read observe args: %v", err)
	}
	wantObserve := []string{"terminal", "session", "observe", "pane-7", "--cols", "80", "--rows", "24"}
	gotObserve := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	if strings.Join(gotObserve, "|") != strings.Join(wantObserve, "|") {
		t.Fatalf("observe args mismatch:\ngot:  %v\nwant: %v", gotObserve, wantObserve)
	}
}

func TestFrameStreamingAndFullDefault(t *testing.T) {
	mockBin := writeMockHerdr(t, `
printf 'not-json-noise\n'
printf '{"type":"terminal.other","bytes":"ignored"}\n'
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"Zmlyc3Q="}\n'
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"c2Vjb25k","full":false}\n'
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"dGhpcmQ="}\n'
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"Zm91cnRo","full":true}\n'
`)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	var mu sync.Mutex
	var events []protocol.Envelope
	if err := mgr.Open(context.Background(), "sid-1", "pane-1", 100, 30, false, func(env protocol.Envelope) {
		mu.Lock()
		events = append(events, env)
		mu.Unlock()
	}); err != nil {
		t.Fatalf("Open: %v", err)
	}

	waitForCondition(t, 3*time.Second, "all events received", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) == 6
	})

	mu.Lock()
	defer mu.Unlock()

	// 0: pty.status live=true
	if events[0].T != "pty.status" || events[0].Live == nil || !*events[0].Live || events[0].Reason != "connected" {
		t.Fatalf("unexpected initial status: %+v", events[0])
	}

	// 1..4: pty.frame
	expected := []struct {
		data string
		full bool
	}{
		{"Zmlyc3Q=", true},   // first frame omitted full -> true
		{"c2Vjb25k", false},  // explicit false
		{"dGhpcmQ=", false},  // subsequent omitted full -> false
		{"Zm91cnRo", true},   // explicit true
	}
	for i, want := range expected {
		ev := events[i+1]
		if ev.T != "pty.frame" || ev.SID != "sid-1" || ev.PaneID != "pane-1" || ev.Enc != "ansi_b64" || ev.Data != want.data {
			t.Fatalf("frame %d mismatch: %+v", i, ev)
		}
		if ev.Full == nil || *ev.Full != want.full {
			t.Fatalf("frame %d full=%v want %v", i, ev.Full, want.full)
		}
	}

	// 5: pty.status live=false
	last := events[5]
	if last.T != "pty.status" || last.Live == nil || *last.Live || last.Reason != "exited" {
		t.Fatalf("unexpected exit status: %+v", last)
	}
}

func TestLargeFrameUpTo4MB(t *testing.T) {
	// Generate ~1.2MB base64 payload (well above default 64KB bufio.Scanner limit, under 4MB).
	payload := make([]byte, 900*1024)
	for i := range payload {
		payload[i] = 'A' + byte(i%26)
	}
	b64 := base64.StdEncoding.EncodeToString(payload)
	frameFile := filepath.Join(t.TempDir(), "bigframe.jsonl")
	line := fmt.Sprintf(`{"type":"terminal.frame","encoding":"ansi","bytes":"%s","full":true}`+"\n", b64)
	if err := os.WriteFile(frameFile, []byte(line), 0o600); err != nil {
		t.Fatalf("write bigframe: %v", err)
	}

	mockBin := writeMockHerdr(t, `cat "$MOCK_BIG_FRAME"`)
	t.Setenv("MOCK_BIG_FRAME", frameFile)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	var mu sync.Mutex
	var gotData string
	var exited bool
	if err := mgr.Open(context.Background(), "big", "pane-big", 120, 40, false, func(env protocol.Envelope) {
		mu.Lock()
		defer mu.Unlock()
		if env.T == "pty.frame" {
			gotData = env.Data
		}
		if env.T == "pty.status" && env.Live != nil && !*env.Live {
			exited = true
		}
	}); err != nil {
		t.Fatalf("Open: %v", err)
	}

	waitForCondition(t, 5*time.Second, "big frame received", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return exited
	})

	mu.Lock()
	defer mu.Unlock()
	if gotData != b64 {
		t.Fatalf("large frame mismatch: got len=%d want len=%d", len(gotData), len(b64))
	}
}

func TestStdinCommandsAndConcurrentWrites(t *testing.T) {
	stdinLog := filepath.Join(t.TempDir(), "stdin.jsonl")
	mockBin := writeMockHerdr(t, `
while IFS= read -r line; do
  printf '%s\n' "$line" >> "$MOCK_STDIN_LOG"
  printf '{"type":"terminal.frame","encoding":"ansi","bytes":"b2s=","full":false}\n'
done
`)
	t.Setenv("MOCK_STDIN_LOG", stdinLog)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	var mu sync.Mutex
	frames := 0
	if err := mgr.Open(context.Background(), "s-io", "pane-io", 80, 24, true, func(env protocol.Envelope) {
		if env.T == "pty.frame" {
			mu.Lock()
			frames++
			mu.Unlock()
		}
	}); err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := mgr.SendInput("s-io", "ls -la\n"); err != nil {
		t.Fatalf("SendInput: %v", err)
	}
	if err := mgr.SendKeys("s-io", []string{"Ctrl+C", "Enter"}); err != nil {
		t.Fatalf("SendKeys: %v", err)
	}
	if err := mgr.Resize("s-io", 132, 43); err != nil {
		t.Fatalf("Resize: %v", err)
	}
	if err := mgr.Scroll("s-io", "up", 15); err != nil {
		t.Fatalf("Scroll: %v", err)
	}

	// Concurrent writes should never interleave broken JSON lines.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = mgr.SendInput("s-io", fmt.Sprintf("cmd-%d", idx))
		}(i)
	}
	wg.Wait()

	waitForCondition(t, 3*time.Second, "12 echo frames", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return frames == 12
	})

	mgr.Close("s-io")

	raw, err := os.ReadFile(stdinLog)
	if err != nil {
		t.Fatalf("read stdin log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 12 {
		t.Fatalf("expected 12 stdin JSON lines, got %d:\n%s", len(lines), string(raw))
	}

	// Verify exact JSON schema of first 4 deterministic commands.
	var cmd0 map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &cmd0); err != nil {
		t.Fatalf("unmarshal line 0: %v", err)
	}
	if cmd0["type"] != "terminal.input" || cmd0["text"] != "ls -la\n" {
		t.Fatalf("unexpected input cmd: %v", cmd0)
	}

	var cmd1 map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &cmd1); err != nil {
		t.Fatalf("unmarshal line 1: %v", err)
	}
	if cmd1["type"] != "terminal.keys" {
		t.Fatalf("unexpected keys cmd: %v", cmd1)
	}
	keysRaw, ok := cmd1["keys"].([]any)
	if !ok || len(keysRaw) != 2 || keysRaw[0] != "Ctrl+C" || keysRaw[1] != "Enter" {
		t.Fatalf("unexpected keys array: %v", cmd1["keys"])
	}

	var cmd2 map[string]any
	if err := json.Unmarshal([]byte(lines[2]), &cmd2); err != nil {
		t.Fatalf("unmarshal line 2: %v", err)
	}
	if cmd2["type"] != "terminal.resize" || cmd2["cols"] != float64(132) || cmd2["rows"] != float64(43) {
		t.Fatalf("unexpected resize cmd: %v", cmd2)
	}

	var cmd3 map[string]any
	if err := json.Unmarshal([]byte(lines[3]), &cmd3); err != nil {
		t.Fatalf("unmarshal line 3: %v", err)
	}
	if cmd3["type"] != "terminal.scroll" || cmd3["direction"] != "up" || cmd3["lines"] != float64(15) {
		t.Fatalf("unexpected scroll cmd: %v", cmd3)
	}

	// Verify remaining 8 lines are valid JSON.
	for i := 4; i < len(lines); i++ {
		var m map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &m); err != nil {
			t.Fatalf("line %d invalid JSON %q: %v", i, lines[i], err)
		}
		if m["type"] != "terminal.input" {
			t.Fatalf("line %d unexpected type: %v", i, m)
		}
	}

	// Sending to closed session returns ErrSessionNotFound.
	if err := mgr.SendInput("s-io", "nope"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound after Close, got %v", err)
	}
}

func TestDuplicateSIDReplacementAndNoOrphanProcesses(t *testing.T) {
	dir := t.TempDir()
	pidFile1 := filepath.Join(dir, "pid1")
	grandFile1 := filepath.Join(dir, "grand1")
	pidFile2 := filepath.Join(dir, "pid2")
	grandFile2 := filepath.Join(dir, "grand2")

	mockBin := writeMockHerdr(t, `
echo "$$" > "$MOCK_PID_FILE"
sleep 60 &
echo "$!" > "$MOCK_GRAND_FILE"
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"cmVhZHk="}\n'
wait
`)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	// Start first session with sid="dup"
	t.Setenv("MOCK_PID_FILE", pidFile1)
	t.Setenv("MOCK_GRAND_FILE", grandFile1)
	ready1 := make(chan struct{}, 1)
	if err := mgr.Open(context.Background(), "dup", "pane-1", 80, 24, false, func(env protocol.Envelope) {
		if env.T == "pty.frame" {
			select {
			case ready1 <- struct{}{}:
			default:
			}
		}
	}); err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	<-ready1

	pid1 := readPID(t, pidFile1)
	grand1 := readPID(t, grandFile1)

	// Open duplicate sid="dup" -> must cleanly kill old process group first.
	t.Setenv("MOCK_PID_FILE", pidFile2)
	t.Setenv("MOCK_GRAND_FILE", grandFile2)
	ready2 := make(chan struct{}, 1)
	if err := mgr.Open(context.Background(), "dup", "pane-2", 80, 24, false, func(env protocol.Envelope) {
		if env.T == "pty.frame" {
			select {
			case ready2 <- struct{}{}:
			default:
			}
		}
	}); err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	<-ready2

	// Both old child and old grandchild must be dead.
	waitForPIDDead(t, pid1, 3*time.Second)
	waitForPIDDead(t, grand1, 3*time.Second)

	pid2 := readPID(t, pidFile2)
	grand2 := readPID(t, grandFile2)

	// CloseAll must kill second session's process group too.
	mgr.CloseAll()
	waitForPIDDead(t, pid2, 3*time.Second)
	waitForPIDDead(t, grand2, 3*time.Second)
}

func TestContextCancellationKillsProcessGroup(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "pid")
	grandFile := filepath.Join(dir, "grand")

	mockBin := writeMockHerdr(t, `
echo "$$" > "$MOCK_PID_FILE"
sleep 60 &
echo "$!" > "$MOCK_GRAND_FILE"
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"cmVhZHk="}\n'
wait
`)
	t.Setenv("MOCK_PID_FILE", pidFile)
	t.Setenv("MOCK_GRAND_FILE", grandFile)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{}, 1)
	exited := make(chan protocol.Envelope, 1)

	if err := mgr.Open(ctx, "ctx-sid", "pane-ctx", 80, 24, false, func(env protocol.Envelope) {
		if env.T == "pty.frame" {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
		if env.T == "pty.status" && env.Live != nil && !*env.Live {
			select {
			case exited <- env:
			default:
			}
		}
	}); err != nil {
		t.Fatalf("Open: %v", err)
	}

	<-ready
	pid := readPID(t, pidFile)
	grand := readPID(t, grandFile)

	cancel()

	select {
	case env := <-exited:
		if env.Reason != "context_canceled" {
			t.Fatalf("expected reason context_canceled, got %q", env.Reason)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pty.status(live=false) after context cancel")
	}

	waitForPIDDead(t, pid, 3*time.Second)
	waitForPIDDead(t, grand, 3*time.Second)
}

func TestOpenWithOptionsSessionFlag(t *testing.T) {
	dir := t.TempDir()
	argsWorkFile := filepath.Join(dir, "work.args")
	argsDefaultFile := filepath.Join(dir, "default.args")

	mockBin := writeMockHerdr(t, `
out_file="$MOCK_ARGS_FILE"
printf '%s\n' "$@" > "$out_file"
printf '{"type":"terminal.frame","encoding":"ansi","bytes":"aGVsbG8="}\n'
`)

	mgr := NewManager(mockBin)
	defer mgr.CloseAll()

	// Non-default session passes --session <name> before terminal session ...
	t.Setenv("MOCK_ARGS_FILE", argsWorkFile)
	exited := make(chan struct{}, 1)
	err := mgr.OpenWithOptions(context.Background(), OpenOptions{
		SID:      "s-work",
		PaneID:   "pane-99",
		Cols:     100,
		Rows:     35,
		Takeover: true,
		Session:  "work",
	}, func(env protocol.Envelope) {
		if env.T == "pty.status" && env.Live != nil && !*env.Live {
			select {
			case exited <- struct{}{}:
			default:
			}
		}
	})
	if err != nil {
		t.Fatalf("OpenWithOptions(work) failed: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for work session exit")
	}

	rawArgs, err := os.ReadFile(argsWorkFile)
	if err != nil {
		t.Fatalf("read work args: %v", err)
	}
	wantWork := []string{"--session", "work", "terminal", "session", "control", "pane-99", "--takeover", "--cols", "100", "--rows", "35"}
	gotWork := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	if strings.Join(gotWork, "|") != strings.Join(wantWork, "|") {
		t.Fatalf("work session args mismatch:\ngot:  %v\nwant: %v", gotWork, wantWork)
	}

	// Session == "default" must omit --session
	t.Setenv("MOCK_ARGS_FILE", argsDefaultFile)
	exited2 := make(chan struct{}, 1)
	err = mgr.OpenWithOptions(context.Background(), OpenOptions{
		SID:      "s-def",
		PaneID:   "pane-1",
		Cols:     80,
		Rows:     24,
		Takeover: false,
		Session:  "default",
	}, func(env protocol.Envelope) {
		if env.T == "pty.status" && env.Live != nil && !*env.Live {
			select {
			case exited2 <- struct{}{}:
			default:
			}
		}
	})
	if err != nil {
		t.Fatalf("OpenWithOptions(default) failed: %v", err)
	}
	select {
	case <-exited2:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for default session exit")
	}

	rawArgs, err = os.ReadFile(argsDefaultFile)
	if err != nil {
		t.Fatalf("read default args: %v", err)
	}
	wantDefault := []string{"terminal", "session", "observe", "pane-1", "--cols", "80", "--rows", "24"}
	gotDefault := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	if strings.Join(gotDefault, "|") != strings.Join(wantDefault, "|") {
		t.Fatalf("default session args mismatch:\ngot:  %v\nwant: %v", gotDefault, wantDefault)
	}

	// Invalid session names must be rejected
	for _, bad := range []string{"../evil", "a/b", `a\b`, "..", ".", "--inject"} {
		if err := mgr.OpenWithOptions(context.Background(), OpenOptions{
			SID:     "s-bad",
			PaneID:  "pane-1",
			Session: bad,
		}, nil); err == nil {
			t.Fatalf("expected invalid session %q to be rejected", bad)
		}
	}
}

func readPID(t *testing.T, path string) int {
	t.Helper()
	var pid int
	waitForCondition(t, 2*time.Second, "pid file "+path, func() bool {
		b, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		s := strings.TrimSpace(string(b))
		if s == "" {
			return false
		}
		v, err := strconv.Atoi(s)
		if err != nil || v <= 0 {
			return false
		}
		pid = v
		return true
	})
	return pid
}
