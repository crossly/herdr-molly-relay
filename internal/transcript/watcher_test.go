package transcript

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWatcherStreamingDebounceCoalescing(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "session.jsonl")
	if err := os.WriteFile(target, []byte("{\"init\":true}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []DeltaEvent
	notifyCh := make(chan DeltaEvent, 32)

	w, err := NewWatcher(func(ev DeltaEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
		select {
		case notifyCh <- ev:
		default:
		}
	})
	if err != nil {
		t.Fatalf("NewWatcher failed: %v", err)
	}
	defer w.Close()

	if err := w.Watch("pane-1", target); err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// Perform a rapid burst of 20 streaming writes inside ~10ms (well within the 60ms debounce window)
	f, err := os.OpenFile(target, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	line := "{\"delta\":\"streaming token chunk\"}\n"
	for i := 0; i < 20; i++ {
		if _, err := f.WriteString(line); err != nil {
			f.Close()
			t.Fatal(err)
		}
		time.Sleep(500 * time.Microsecond)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	expectedInfo, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}

	// Wait for the coalesced event
	var last DeltaEvent
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-notifyCh:
			last = ev
			if ev.SizeBytes == expectedInfo.Size() {
				goto doneWait
			}
		case <-deadline:
			t.Fatalf("timed out waiting for DeltaEvent with final size %d (last=%+v)", expectedInfo.Size(), last)
		}
	}
doneWait:
	// Wait one more debounce interval to confirm no storm of extra events arrives
	time.Sleep(120 * time.Millisecond)

	mu.Lock()
	count := len(events)
	mu.Unlock()

	if count == 0 || count > 3 {
		t.Fatalf("expected coalesced event count in [1..3], got %d", count)
	}
	if last.PaneID != "pane-1" || last.Path != target || last.SizeBytes != expectedInfo.Size() || last.MtimeMs <= 0 {
		t.Fatalf("unexpected final DeltaEvent: %+v (want size %d)", last, expectedInfo.Size())
	}
}

func TestWatcherAtomicRenameCreateAndTruncate(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "rollout.jsonl")

	ch := make(chan DeltaEvent, 16)
	w, err := NewWatcher(func(ev DeltaEvent) {
		ch <- ev
	})
	if err != nil {
		t.Fatalf("NewWatcher failed: %v", err)
	}
	defer w.Close()

	// Watch before file exists (parent dir exists!)
	if err := w.Watch("pane-atomic", target); err != nil {
		t.Fatalf("Watch on not-yet-created file failed: %v", err)
	}

	// 1. Create file
	content1 := "{\"step\":1}\n"
	if err := os.WriteFile(target, []byte(content1), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForSize := func(want int64) {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case ev := <-ch:
				if ev.PaneID == "pane-atomic" && ev.SizeBytes == want {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for size %d", want)
			}
		}
	}
	waitForSize(int64(len(content1)))

	// 2. Atomic rename replacement (write tmp -> rename over target)
	tmpFile := filepath.Join(dir, "rollout.jsonl.tmp")
	content2 := "{\"step\":1}\n{\"step\":2,\"atomic\":true}\n"
	if err := os.WriteFile(tmpFile, []byte(content2), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpFile, target); err != nil {
		t.Fatal(err)
	}
	waitForSize(int64(len(content2)))

	// 3. Truncate to shorter content
	content3 := "{}\n"
	if err := os.WriteFile(target, []byte(content3), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForSize(int64(len(content3)))
}

func TestWatcherMultiPaneSameDirAndUnwatch(t *testing.T) {
	dir := t.TempDir()
	fileA := filepath.Join(dir, "a.jsonl")
	fileB := filepath.Join(dir, "b.jsonl")
	if err := os.WriteFile(fileA, []byte("a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("b\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ch := make(chan DeltaEvent, 32)
	w, err := NewWatcher(func(ev DeltaEvent) {
		ch <- ev
	})
	if err != nil {
		t.Fatalf("NewWatcher failed: %v", err)
	}
	defer w.Close()

	if err := w.Watch("pane-a", fileA); err != nil {
		t.Fatal(err)
	}
	if err := w.Watch("pane-b", fileB); err != nil {
		t.Fatal(err)
	}

	// Write only to fileA -> only pane-a should fire
	if err := os.WriteFile(fileA, []byte("a-updated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-ch:
		if ev.PaneID != "pane-a" || ev.SizeBytes != 10 {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for pane-a event")
	}

	// Unwatch pane-a; pane-b must still watch the shared parent directory!
	w.Unwatch("pane-a")
	if err := os.WriteFile(fileA, []byte("a-ignored-after-unwatch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("b-still-watched\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	gotB := false
	deadline := time.After(2 * time.Second)
	for !gotB {
		select {
		case ev := <-ch:
			if ev.PaneID == "pane-a" {
				t.Fatalf("received event for unwatched pane-a: %+v", ev)
			}
			if ev.PaneID == "pane-b" && ev.SizeBytes == 16 {
				gotB = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for pane-b event after unwatching pane-a")
		}
	}
}

func TestWatcherCallbackUnwatchAndCloseIdempotent(t *testing.T) {
	dir := t.TempDir()
	fileA := filepath.Join(dir, "one.jsonl")
	fileB := filepath.Join(dir, "two.jsonl")
	_ = os.WriteFile(fileA, []byte("1\n"), 0o644)
	_ = os.WriteFile(fileB, []byte("2\n"), 0o644)

	done := make(chan struct{}, 1)
	var w *Watcher
	var err error
	w, err = NewWatcher(func(ev DeltaEvent) {
		// Re-entrant Unwatch inside callback must not deadlock!
		w.Unwatch(ev.PaneID)
		select {
		case done <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := w.Watch("pane-x", fileA); err != nil {
		t.Fatal(err)
	}
	// Re-watch same pane on a different file
	if err := w.Watch("pane-x", fileB); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("2-updated\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for re-watched pane callback")
	}

	if err := w.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}
	if err := w.Watch("pane-after-close", fileA); err == nil {
		t.Fatalf("Watch after Close should return error")
	}
}

func TestWatcherSymlinkDirCanonicalization(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(base, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}

	fileA := filepath.Join(linkDir, "a.jsonl")
	fileB := filepath.Join(realDir, "b.jsonl")
	if err := os.WriteFile(fileA, []byte("a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("b\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ch := make(chan DeltaEvent, 32)
	w, err := NewWatcher(func(ev DeltaEvent) {
		ch <- ev
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	// Watch fileA via symlink path and fileB via real path; both must share ONE canonical dirRefs entry.
	if err := w.Watch("pane-link", fileA); err != nil {
		t.Fatalf("Watch via symlink failed: %v", err)
	}
	if err := w.Watch("pane-real", fileB); err != nil {
		t.Fatalf("Watch via real path failed: %v", err)
	}

	canonDir, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatal(err)
	}
	canonDir = filepath.Clean(canonDir)

	w.mu.Lock()
	refCount := w.dirRefs[canonDir]
	dirKeys := len(w.dirRefs)
	paneMapLen := len(w.dirPanes[canonDir])
	w.mu.Unlock()

	if dirKeys != 1 || refCount != 2 || paneMapLen != 2 {
		t.Fatalf("expected unified canonical watch (dirKeys=1, refCount=2, paneMapLen=2), got dirKeys=%d refCount=%d paneMapLen=%d", dirKeys, refCount, paneMapLen)
	}

	// Unwatching pane-link must decrement canonical refcount to 1 and keep pane-real active.
	w.Unwatch("pane-link")

	w.mu.Lock()
	refCountAfter := w.dirRefs[canonDir]
	w.mu.Unlock()
	if refCountAfter != 1 {
		t.Fatalf("expected canonical refCount=1 after unwatching symlink pane, got %d", refCountAfter)
	}

	if err := os.WriteFile(fileB, []byte("b-after-unwatch-link\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-ch:
			if ev.PaneID == "pane-real" && ev.SizeBytes == 21 {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for pane-real event after unwatching symlink pane")
		}
	}
}

func TestWatcherMaxWatchesLimit(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWatcher(func(DeltaEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if MaxWatches != 512 {
		t.Fatalf("expected default MaxWatches=512, got %d", MaxWatches)
	}

	// Exercise configurable cap
	w.SetMaxWatches(3)
	for i := 0; i < 3; i++ {
		p := filepath.Join(dir, fmt.Sprintf("f-%d.jsonl", i))
		if err := os.WriteFile(p, []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := w.Watch(fmt.Sprintf("pane-%d", i), p); err != nil {
			t.Fatalf("Watch %d failed unexpectedly: %v", i, err)
		}
	}

	// Updating an existing pane at capacity must still succeed.
	retarget := filepath.Join(dir, "retarget.jsonl")
	_ = os.WriteFile(retarget, []byte("{}\n"), 0o644)
	if err := w.Watch("pane-0", retarget); err != nil {
		t.Fatalf("re-watching existing pane at capacity should succeed: %v", err)
	}

	// Adding a 4th distinct pane must fail with limit error.
	extra := filepath.Join(dir, "extra.jsonl")
	_ = os.WriteFile(extra, []byte("{}\n"), 0o644)
	if err := w.Watch("pane-overflow", extra); err == nil {
		t.Fatalf("expected error when exceeding max watch limit")
	}

	// Unwatching one pane frees a slot.
	w.Unwatch("pane-1")
	if err := w.Watch("pane-overflow", extra); err != nil {
		t.Fatalf("Watch after freeing a slot should succeed: %v", err)
	}
}
