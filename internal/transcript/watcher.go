package transcript

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

const defaultDebounceInterval = 60 * time.Millisecond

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
	dir     string
	realDir string
	base    string
	timer   *time.Timer
}

// Watcher watches transcript files by monitoring their parent directories with fsnotify
// and coalescing bursts of writes with a 60ms per-pane debounce window.
type Watcher struct {
	fsw      *fsnotify.Watcher
	onDelta  func(DeltaEvent)
	debounce time.Duration

	mu       sync.Mutex
	closed   bool
	panes    map[string]*watchedPane
	dirPanes map[string]map[string]*watchedPane
	dirRefs  map[string]int

	done chan struct{}
}

// NewWatcher creates a new transcript Watcher that delivers coalesced DeltaEvents to onDelta.
func NewWatcher(onDelta func(DeltaEvent)) (*Watcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	w := &Watcher{
		fsw:      fsw,
		onDelta:  onDelta,
		debounce: defaultDebounceInterval,
		panes:    make(map[string]*watchedPane),
		dirPanes: make(map[string]map[string]*watchedPane),
		dirRefs:  make(map[string]int),
		done:     make(chan struct{}),
	}
	go w.loop()
	return w, nil
}

// Watch registers or updates a transcript watch for paneID on absPath.
// Watching the parent directory ensures atomic rename, truncate, and create operations are detected.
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

	if existing, ok := w.panes[paneID]; ok {
		if existing.path == cleanPath {
			return nil
		}
		w.unwatchLocked(paneID)
	}

	if w.dirRefs[dir] == 0 {
		if err := w.fsw.Add(dir); err != nil {
			return err
		}
	}

	wp := &watchedPane{
		paneID:  paneID,
		path:    cleanPath,
		dir:     dir,
		realDir: realDir,
		base:    base,
	}
	w.panes[paneID] = wp
	w.dirRefs[dir]++
	if w.dirPanes[dir] == nil {
		w.dirPanes[dir] = make(map[string]*watchedPane)
	}
	w.dirPanes[dir][paneID] = wp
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

	if m := w.dirPanes[wp.dir]; m != nil {
		delete(m, paneID)
		if len(m) == 0 {
			delete(w.dirPanes, wp.dir)
		}
	}

	w.dirRefs[wp.dir]--
	if w.dirRefs[wp.dir] <= 0 {
		delete(w.dirRefs, wp.dir)
		_ = w.fsw.Remove(wp.dir)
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
	evBase := filepath.Base(evPath)

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return
	}

	// Fast path: direct match on watched directory key.
	if m, ok := w.dirPanes[evDir]; ok {
		for _, wp := range m {
			if wp.base == evBase {
				w.scheduleFlushLocked(wp)
			}
		}
		return
	}

	// Fallback path: handle symlink-resolved directory differences (e.g. /var -> /private/var on macOS).
	for _, wp := range w.panes {
		if wp.base == evBase && (wp.realDir == evDir || wp.path == evPath) {
			w.scheduleFlushLocked(wp)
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
