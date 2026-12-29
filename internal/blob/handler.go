package blob

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	defaultMaxUploadBytes int64 = 20 << 20 // 20 MiB
	defaultReadMaxBytes   int64 = 5 << 20  // 5 MiB
	hardReadMaxBytes      int64 = 20 << 20 // 20 MiB
	uploadReadDeadline          = 60 * time.Second
	readWriteDeadline           = 30 * time.Second
)

// PathResolver validates and resolves a raw client path to an authorized local path.
type PathResolver func(rawPath string) (string, error)

// Handler serves HTTP blob upload and read endpoints.
type Handler struct {
	uploadRoot     string
	maxUploadBytes int64
	resolve        PathResolver
	seq            atomic.Uint64
}

type uploadResponse struct {
	OK         bool   `json:"ok"`
	RemotePath string `json:"remote_path"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
}

type errorResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error"`
}

// NewHandler creates a blob HTTP handler with the given upload root, upload byte limit, and path resolver.
func NewHandler(uploadRoot string, maxUploadBytes int64, resolve PathResolver) *Handler {
	if strings.TrimSpace(uploadRoot) == "" {
		uploadRoot = filepath.Join(os.TempDir(), "herdr-molly-uploads")
	}
	if maxUploadBytes <= 0 {
		maxUploadBytes = defaultMaxUploadBytes
	}
	return &Handler{
		uploadRoot:     filepath.Clean(uploadRoot),
		maxUploadBytes: maxUploadBytes,
		resolve:        resolve,
	}
}

// HandleUpload handles POST /v1/blobs/upload?pane_id=...&name=...
func (h *Handler) HandleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(uploadReadDeadline))

	rawPane := r.URL.Query().Get("pane_id")
	rawName := r.URL.Query().Get("name")

	safePane, err := sanitizeSegment(rawPane, "default")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid pane_id: %v", err))
		return
	}
	safeName, err := sanitizeSegment(rawName, "upload.bin")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid name: %v", err))
		return
	}

	absRoot, err := filepath.Abs(h.uploadRoot)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to resolve upload root")
		return
	}
	if err := ensureSafeUploadDir(absRoot); err != nil {
		writeJSONError(w, http.StatusForbidden, fmt.Sprintf("unsafe upload root: %v", err))
		return
	}

	paneDir := filepath.Join(absRoot, safePane)
	if !isWithinRoot(absRoot, paneDir) {
		writeJSONError(w, http.StatusBadRequest, "path traversal rejected")
		return
	}
	if err := ensureSafeUploadDir(paneDir); err != nil {
		writeJSONError(w, http.StatusForbidden, fmt.Sprintf("unsafe upload directory: %v", err))
		return
	}

	destName := fmt.Sprintf("%d-%s", time.Now().UnixMilli(), safeName)
	destPath := filepath.Join(paneDir, destName)
	if _, statErr := os.Stat(destPath); statErr == nil {
		n := h.seq.Add(1)
		destName = fmt.Sprintf("%d-%d-%s", time.Now().UnixMilli(), n, safeName)
		destPath = filepath.Join(paneDir, destName)
	}
	if !isWithinRoot(absRoot, destPath) {
		writeJSONError(w, http.StatusBadRequest, "path traversal rejected")
		return
	}

	// Enforce hard upload size limit.
	body := http.MaxBytesReader(w, r.Body, h.maxUploadBytes)
	defer body.Close()

	tmpFile, err := os.CreateTemp(paneDir, ".upload-*")
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to create temporary upload file")
		return
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(tmpFile, hasher), body)
	closeErr := tmpFile.Close()

	if copyErr != nil {
		var maxErr *http.MaxBytesError
		if errors.As(copyErr, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("upload exceeds %d bytes limit", h.maxUploadBytes))
			return
		}
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("failed to read upload body: %v", copyErr))
		return
	}
	if closeErr != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to finalize upload file")
		return
	}

	if err := os.Chmod(tmpPath, 0o600); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to set upload permissions")
		return
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to commit upload file")
		return
	}
	cleanupTmp = false

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(uploadResponse{
		OK:         true,
		RemotePath: destPath,
		Size:       written,
		SHA256:     hex.EncodeToString(hasher.Sum(nil)),
	})
}

// HandleRead handles GET /v1/blobs/read?path=...&max_bytes=...
func (h *Handler) HandleRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(readWriteDeadline))

	rawPath := r.URL.Query().Get("path")
	if strings.TrimSpace(rawPath) == "" {
		writeJSONError(w, http.StatusBadRequest, "missing path parameter")
		return
	}

	maxBytes := defaultReadMaxBytes
	if rawMax := strings.TrimSpace(r.URL.Query().Get("max_bytes")); rawMax != "" {
		parsed, err := strconv.ParseInt(rawMax, 10, 64)
		if err != nil || parsed <= 0 {
			writeJSONError(w, http.StatusBadRequest, "invalid max_bytes parameter")
			return
		}
		if parsed > hardReadMaxBytes {
			parsed = hardReadMaxBytes
		}
		maxBytes = parsed
	}

	if h.resolve == nil {
		writeJSONError(w, http.StatusForbidden, "blob path resolver not configured")
		return
	}

	resolvedPath, err := h.resolve(rawPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeJSONError(w, http.StatusNotFound, "file not found")
			return
		}
		writeJSONError(w, http.StatusForbidden, fmt.Sprintf("path denied: %v", err))
		return
	}

	f, err := os.Open(resolvedPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeJSONError(w, http.StatusNotFound, "file not found")
			return
		}
		if errors.Is(err, os.ErrPermission) {
			writeJSONError(w, http.StatusForbidden, "permission denied")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "failed to open file")
		return
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to stat file")
		return
	}
	if !info.Mode().IsRegular() {
		writeJSONError(w, http.StatusBadRequest, "path is not a regular file")
		return
	}
	if info.Size() > maxBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("file size %d exceeds max_bytes %d", info.Size(), maxBytes))
		return
	}

	etag := fmt.Sprintf("\"%d-%d\"", info.Size(), info.ModTime().UnixNano())
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, max-age=60")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	contentType := mime.TypeByExtension(filepath.Ext(resolvedPath))
	if contentType == "" {
		var sniff [512]byte
		n, readErr := f.Read(sniff[:])
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			writeJSONError(w, http.StatusInternalServerError, "failed to inspect file content")
			return
		}
		contentType = http.DetectContentType(sniff[:n])
		if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
			writeJSONError(w, http.StatusInternalServerError, "failed to rewind file")
			return
		}
	}

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.WriteHeader(http.StatusOK)

	if r.Method == http.MethodHead {
		return
	}
	_, _ = io.Copy(w, io.LimitReader(f, info.Size()))
}

// sanitizeSegment validates against path traversal and restricts characters to [A-Za-z0-9._-].
func sanitizeSegment(raw, fallback string) (string, error) {
	if raw == "" {
		return fallback, nil
	}
	if strings.ContainsRune(raw, '\x00') ||
		strings.Contains(raw, "/") ||
		strings.Contains(raw, "\\") ||
		strings.Contains(raw, "..") {
		return "", errors.New("path traversal characters not allowed")
	}

	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if isAlphaNum || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}

	out := strings.TrimLeft(b.String(), ".")
	if out == "" {
		return "", errors.New("empty segment after sanitization")
	}
	return out, nil
}

func ensureSafeUploadDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return mkErr
		}
		info, err = os.Lstat(dir)
		if err != nil {
			return err
		}
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("symlink is not allowed")
	}
	if !info.IsDir() {
		return errors.New("path is not a directory")
	}
	return nil
}

func isWithinRoot(absRoot, target string) bool {
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

func etagMatches(headerVal, etag string) bool {
	if strings.TrimSpace(headerVal) == "" {
		return false
	}
	for _, part := range strings.Split(headerVal, ",") {
		cand := strings.TrimSpace(part)
		if cand == "*" {
			return true
		}
		if cand == etag {
			return true
		}
		if strings.HasPrefix(cand, "W/") && strings.TrimSpace(cand[2:]) == etag {
			return true
		}
	}
	return false
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorResponse{
		OK:    false,
		Error: msg,
	})
}
