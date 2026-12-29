package transcript

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

const (
	defaultDebounceInterval = 60 * time.Millisecond
	// MaxWatches is the default global cap on concurrently watched transcript panes.
	MaxWatches = 512
)

// DeltaEvent notifies subscribers when a watched transcript file changes on disk.
type DeltaEvent struct {
	PaneID    string `json:"pane_id"`
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	MtimeMs   int64  `json:"mtime_ms"`
}

type watchedPane struct {
	paneID  string
	path    string
	realDir string
	base    string
	timer   *time.Timer
}

// Watcher watches transcript files by monitoring their canonicalized parent directories with fsnotify
// and coalescing bursts of writes with a 60ms per-pane debounce window.
type Watcher struct {
	fsw      *fsnotify.Watcher
	onDelta  func(DeltaEvent)
	debounce time.Duration

	mu         sync.Mutex
	closed     bool
	maxWatches int
	panes      map[string]*watchedPane
	dirPanes   map[string]map[string]*watchedPane
	dirRefs    map[string]int

	done chan struct{}
}

// NewWatcher creates a new transcript Watcher that delivers coalesced DeltaEvents to onDelta.
func NewWatcher(onDelta func(DeltaEvent)) (*Watcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	w := &Watcher{
		fsw:        fsw,
		onDelta:    onDelta,
		debounce:   defaultDebounceInterval,
		maxWatches: MaxWatches,
		panes:      make(map[string]*watchedPane),
		dirPanes:   make(map[string]map[string]*watchedPane),
		dirRefs:    make(map[string]int),
		done:       make(chan struct{}),
	}
	go w.loop()
	return w, nil
}

// SetMaxWatches updates the maximum number of concurrently watched panes.
// Values <= 0 reset to MaxWatches.
func (w *Watcher) SetMaxWatches(limit int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if limit <= 0 {
		w.maxWatches = MaxWatches
	} else {
		w.maxWatches = limit
	}
}

// Watch registers or updates a transcript watch for paneID on absPath.
// Watching the canonicalized parent directory ensures atomic rename, truncate, and create operations
// are detected without refcount splits across symlinks (e.g. macOS /tmp vs /private/tmp).
func (w *Watcher) Watch(paneID, absPath string) error {
	if paneID == "" {
		return errors.New("paneID is empty")
	}
	if absPath == "" {
		return errors.New("absPath is empty")
	}
	cleanPath := filepath.Clean(absPath)
	if !filepath.IsAbs(cleanPath) {
		abs, err := filepath.Abs(cleanPath)
		if err != nil {
			return err
		}
		cleanPath = abs
	}

	dir := filepath.Clean(filepath.Dir(cleanPath))
	base := filepath.Base(cleanPath)
	realDir := dir
	if rp, err := filepath.EvalSymlinks(dir); err == nil {
		realDir = filepath.Clean(rp)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("watcher is closed")
	}

	existing, hasExisting := w.panes[paneID]
	if hasExisting && existing.path == cleanPath {
		return nil
	}

	maxW := w.maxWatches
	if maxW <= 0 {
		maxW = MaxWatches
	}
	if !hasExisting && len(w.panes) >= maxW {
		return fmt.Errorf("transcript watch limit (%d) exceeded", maxW)
	}

	if w.dirRefs[realDir] == 0 {
		if err := w.fsw.Add(realDir); err != nil {
			return err
		}
	}
	// Reserve refcount on realDir before unwatching old entry so same-dir re-watches never flap fsnotify.
	w.dirRefs[realDir]++

	if hasExisting {
		w.unwatchLocked(paneID)
	}

	wp := &watchedPane{
		paneID:  paneID,
		path:    cleanPath,
		realDir: realDir,
		base:    base,
	}
	w.panes[paneID] = wp
	if w.dirPanes[realDir] == nil {
		w.dirPanes[realDir] = make(map[string]*watchedPane)
	}
	w.dirPanes[realDir][paneID] = wp
	return nil
}

// Unwatch stops watching the transcript associated with paneID.
func (w *Watcher) Unwatch(paneID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.unwatchLocked(paneID)
}

func (w *Watcher) unwatchLocked(paneID string) {
	wp, ok := w.panes[paneID]
	if !ok {
		return
	}
	if wp.timer != nil {
		wp.timer.Stop()
		wp.timer = nil
	}
	delete(w.panes, paneID)

	if m := w.dirPanes[wp.realDir]; m != nil {
		delete(m, paneID)
		if len(m) == 0 {
			delete(w.dirPanes, wp.realDir)
		}
	}

	w.dirRefs[wp.realDir]--
	if w.dirRefs[wp.realDir] <= 0 {
		delete(w.dirRefs, wp.realDir)
		_ = w.fsw.Remove(wp.realDir)
	}
}

// Close shuts down the underlying fsnotify watcher and cancels all pending debounce timers.
func (w *Watcher) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	for _, wp := range w.panes {
		if wp.timer != nil {
			wp.timer.Stop()
			wp.timer = nil
		}
	}
	w.panes = make(map[string]*watchedPane)
	w.dirPanes = make(map[string]map[string]*watchedPane)
	w.dirRefs = make(map[string]int)
	w.mu.Unlock()

	err := w.fsw.Close()
	<-w.done
	return err
}

func (w *Watcher) loop() {
	defer close(w.done)
	for {
		select {
		case ev, ok := <-w.fsw.Events:
			if !ok {
				return
			}
			w.handleEvent(ev)
		case _, ok := <-w.fsw.Errors:
			if !ok {
				return
			}
		}
	}
}

func (w *Watcher) handleEvent(ev fsnotify.Event) {
	if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
		return
	}
	evPath := filepath.Clean(ev.Name)
	evDir := filepath.Clean(filepath.Dir(evPath))
	evRealDir := evDir
	if rp, err := filepath.EvalSymlinks(evDir); err == nil {
		evRealDir = filepath.Clean(rp)
	}
	evBase := filepath.Base(evPath)

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return
	}

	// Canonicalized directory lookup.
	if m, ok := w.dirPanes[evRealDir]; ok {
		for _, wp := range m {
			if wp.base == evBase {
				w.scheduleFlushLocked(wp)
			}
		}
		return
	}
	if evDir != evRealDir {
		if m, ok := w.dirPanes[evDir]; ok {
			for _, wp := range m {
				if wp.base == evBase {
					w.scheduleFlushLocked(wp)
				}
			}
		}
	}
}

func (w *Watcher) scheduleFlushLocked(wp *watchedPane) {
	if wp.timer != nil {
		// Coalesce into the active 60ms window without starving continuous streaming writes.
		return
	}
	paneID := wp.paneID
	wp.timer = time.AfterFunc(w.debounce, func() {
		w.flushPane(paneID, wp)
	})
}

func (w *Watcher) flushPane(paneID string, expected *watchedPane) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	cur, ok := w.panes[paneID]
	if !ok || cur != expected {
		w.mu.Unlock()
		return
	}
	cur.timer = nil
	path := cur.path
	cb := w.onDelta
	w.mu.Unlock()

	if cb == nil {
		return
	}
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return
	}
	cb(DeltaEvent{
		PaneID:    paneID,
		Path:      path,
		SizeBytes: info.Size(),
		MtimeMs:   info.ModTime().UnixMilli(),
	})
}
