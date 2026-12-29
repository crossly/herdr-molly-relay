package blob

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func rootConfinedResolver(root string) PathResolver {
	absRoot, _ := filepath.Abs(root)
	return func(rawPath string) (string, error) {
		var candidate string
		if filepath.IsAbs(rawPath) {
			candidate = filepath.Clean(rawPath)
		} else {
			candidate = filepath.Join(absRoot, filepath.Clean(rawPath))
		}
		absCand, err := filepath.Abs(candidate)
		if err != nil {
			return "", err
		}
		rel, err := filepath.Rel(absRoot, absCand)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", errors.New("outside allowed root")
		}
		return absCand, nil
	}
}

func TestHandleUploadSuccessAndSanitization(t *testing.T) {
	uploadRoot := t.TempDir()
	h := NewHandler(uploadRoot, 1024*1024, rootConfinedResolver(uploadRoot))

	payload := []byte("hello herdr blob upload payload\x00\x01\x02")
	wantHash := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(wantHash[:])

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/blobs/upload?pane_id=pane_01&name="+url.QueryEscape("my photo (1).png"),
		bytes.NewReader(payload),
	)
	rec := httptest.NewRecorder()
	h.HandleUpload(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200; body=%s", rec.Code, rec.Body.String())
	}

	var resp struct {
		OK         bool   `json:"ok"`
		RemotePath string `json:"remote_path"`
		Size       int64  `json:"size"`
		SHA256     string `json:"sha256"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !resp.OK || resp.Size != int64(len(payload)) || resp.SHA256 != wantSHA {
		t.Fatalf("unexpected upload response: %+v", resp)
	}

	absRoot, _ := filepath.Abs(uploadRoot)
	if !strings.HasPrefix(resp.RemotePath, filepath.Join(absRoot, "pane_01")+string(filepath.Separator)) {
		t.Fatalf("remote_path %q not under pane_01 dir", resp.RemotePath)
	}
	if !strings.HasSuffix(resp.RemotePath, "-my_photo__1_.png") {
		t.Fatalf("expected sanitized filename suffix, got %q", resp.RemotePath)
	}

	diskBytes, err := os.ReadFile(resp.RemotePath)
	if err != nil {
		t.Fatalf("read uploaded file: %v", err)
	}
	if !bytes.Equal(diskBytes, payload) {
		t.Fatalf("disk content mismatch")
	}

	// Verify round-trip read back + ETag 304.
	readReq := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path="+url.QueryEscape(resp.RemotePath), nil)
	readRec := httptest.NewRecorder()
	h.HandleRead(readRec, readReq)
	if readRec.Code != http.StatusOK {
		t.Fatalf("read status=%d body=%s", readRec.Code, readRec.Body.String())
	}
	if !bytes.Equal(readRec.Body.Bytes(), payload) {
		t.Fatalf("read body mismatch")
	}
	etag := readRec.Header().Get("ETag")
	if etag == "" {
		t.Fatal("missing ETag header")
	}
	if gotCC := readRec.Header().Get("Cache-Control"); gotCC != "private, max-age=60" {
		t.Fatalf("Cache-Control=%q want %q", gotCC, "private, max-age=60")
	}
	if ct := readRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "image/png") {
		t.Fatalf("Content-Type=%q want image/png", ct)
	}

	// Second read with If-None-Match -> 304 Not Modified.
	readReq304 := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path="+url.QueryEscape(resp.RemotePath), nil)
	readReq304.Header.Set("If-None-Match", etag)
	readRec304 := httptest.NewRecorder()
	h.HandleRead(readRec304, readReq304)
	if readRec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", readRec304.Code)
	}
	if readRec304.Body.Len() != 0 {
		t.Fatalf("expected empty 304 body, got %d bytes", readRec304.Body.Len())
	}
	if readRec304.Header().Get("ETag") != etag {
		t.Fatalf("expected ETag preserved on 304, got %q", readRec304.Header().Get("ETag"))
	}
}

func TestHandleUploadTraversalRejection(t *testing.T) {
	uploadRoot := t.TempDir()
	h := NewHandler(uploadRoot, 1024*1024, rootConfinedResolver(uploadRoot))

	cases := []struct {
		name   string
		paneID string
		file   string
	}{
		{"pane dotdot", "../../etc", "ok.txt"},
		{"name dotdot", "pane1", "../../../etc/passwd"},
		{"name slash", "pane1", "sub/file.txt"},
		{"name backslash", "pane1", `sub\file.txt`},
		{"pane slash", "a/b", "file.txt"},
		{"name only dots", "pane1", "..."},
		{"name null byte", "pane1", "evil\x00.png"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := url.Values{}
			q.Set("pane_id", tc.paneID)
			q.Set("name", tc.file)
			req := httptest.NewRequest(http.MethodPost, "/v1/blobs/upload?"+q.Encode(), strings.NewReader("data"))
			rec := httptest.NewRecorder()
			h.HandleUpload(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("case %s: status=%d want 400; body=%s", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestHandleUploadOversizedRejection(t *testing.T) {
	uploadRoot := t.TempDir()
	const limit = 256
	h := NewHandler(uploadRoot, limit, rootConfinedResolver(uploadRoot))

	oversized := bytes.Repeat([]byte("X"), limit+100)
	req := httptest.NewRequest(http.MethodPost, "/v1/blobs/upload?pane_id=p1&name=big.bin", bytes.NewReader(oversized))
	rec := httptest.NewRecorder()
	h.HandleUpload(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d want 413; body=%s", rec.Code, rec.Body.String())
	}

	// Verify no partial/temp file left behind.
	entries, err := os.ReadDir(filepath.Join(uploadRoot, "p1"))
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 files left after rejected upload, found %d", len(entries))
	}
}

func TestHandleReadTraversalOversizedAndSniffing(t *testing.T) {
	root := t.TempDir()
	h := NewHandler(root, 1024*1024, rootConfinedResolver(root))

	// Create an extensionless text file to test http.DetectContentType fallback.
	noExtPath := filepath.Join(root, "README")
	content := []byte("plain text without extension\n")
	if err := os.WriteFile(noExtPath, content, 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	// 1. Sniffed Content-Type & weak ETag match.
	req := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path=README", nil)
	rec := httptest.NewRecorder()
	h.HandleRead(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200; body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("expected sniffed text/plain, got %q", ct)
	}
	if !bytes.Equal(rec.Body.Bytes(), content) {
		t.Fatalf("content mismatch: got %q", rec.Body.String())
	}
	etag := rec.Header().Get("ETag")

	// Multi-value If-None-Match with W/ prefix should return 304.
	reqWeak := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path=README", nil)
	reqWeak.Header.Set("If-None-Match", `"other", W/`+etag)
	recWeak := httptest.NewRecorder()
	h.HandleRead(recWeak, reqWeak)
	if recWeak.Code != http.StatusNotModified {
		t.Fatalf("expected 304 on weak ETag match, got %d", recWeak.Code)
	}

	// 2. Traversal rejected by resolver -> 403 Forbidden.
	reqTrav := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path="+url.QueryEscape("../../etc/passwd"), nil)
	recTrav := httptest.NewRecorder()
	h.HandleRead(recTrav, reqTrav)
	if recTrav.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for traversal, got %d; body=%s", recTrav.Code, recTrav.Body.String())
	}

	// 3. Oversized file rejected by max_bytes -> 413 Request Entity Too Large.
	reqOver := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path=README&max_bytes=10", nil)
	recOver := httptest.NewRecorder()
	h.HandleRead(recOver, reqOver)
	if recOver.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized read, got %d; body=%s", recOver.Code, recOver.Body.String())
	}

	// 4. Invalid max_bytes -> 400 Bad Request.
	reqBadMax := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path=README&max_bytes=-5", nil)
	recBadMax := httptest.NewRecorder()
	h.HandleRead(recBadMax, reqBadMax)
	if recBadMax.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid max_bytes, got %d", recBadMax.Code)
	}

	// 5. Missing file -> 404 Not Found.
	reqMissing := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path=does-not-exist.txt", nil)
	recMissing := httptest.NewRecorder()
	h.HandleRead(recMissing, reqMissing)
	if recMissing.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing file, got %d", recMissing.Code)
	}

	// 6. Directory -> 400 Bad Request.
	subDir := filepath.Join(root, "adir")
	if err := os.MkdirAll(subDir, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	reqDir := httptest.NewRequest(http.MethodGet, "/v1/blobs/read?path=adir", nil)
	recDir := httptest.NewRecorder()
	h.HandleRead(recDir, reqDir)
	if recDir.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for directory, got %d", recDir.Code)
	}
}

func TestMethodGuards(t *testing.T) {
	root := t.TempDir()
	h := NewHandler(root, 1024, rootConfinedResolver(root))

	recUpload := httptest.NewRecorder()
	h.HandleUpload(recUpload, httptest.NewRequest(http.MethodGet, "/v1/blobs/upload", nil))
	if recUpload.Code != http.StatusMethodNotAllowed {
		t.Fatalf("upload GET status=%d want 405", recUpload.Code)
	}

	recRead := httptest.NewRecorder()
	h.HandleRead(recRead, httptest.NewRequest(http.MethodPost, "/v1/blobs/read?path=a", nil))
	if recRead.Code != http.StatusMethodNotAllowed {
		t.Fatalf("read POST status=%d want 405", recRead.Code)
	}
}

func TestUploadRootSymlinkRejectedAndCreated0700(t *testing.T) {
	base := t.TempDir()

	// 1. Symlink uploadRoot must be rejected before any write occurs.
	realTarget := filepath.Join(base, "real-target")
	if err := os.MkdirAll(realTarget, 0o700); err != nil {
		t.Fatal(err)
	}
	symRoot := filepath.Join(base, "sym-uploads")
	if err := os.Symlink(realTarget, symRoot); err != nil {
		t.Fatal(err)
	}

	hSym := NewHandler(symRoot, 1024*1024, rootConfinedResolver(symRoot))
	req := httptest.NewRequest(http.MethodPost, "/v1/blobs/upload?pane_id=p1&name=a.txt", strings.NewReader("payload"))
	rec := httptest.NewRecorder()
	hSym.HandleUpload(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("symlink uploadRoot status=%d want 403; body=%s", rec.Code, rec.Body.String())
	}
	entries, err := os.ReadDir(realTarget)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no files written through symlink uploadRoot, found %d", len(entries))
	}

	// 2. Non-existent uploadRoot is created with 0700 permissions.
	freshRoot := filepath.Join(base, "fresh-uploads")
	hFresh := NewHandler(freshRoot, 1024*1024, rootConfinedResolver(freshRoot))
	req2 := httptest.NewRequest(http.MethodPost, "/v1/blobs/upload?pane_id=p1&name=ok.txt", strings.NewReader("ok"))
	rec2 := httptest.NewRecorder()
	hFresh.HandleUpload(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("fresh uploadRoot status=%d want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	rootInfo, err := os.Lstat(freshRoot)
	if err != nil {
		t.Fatal(err)
	}
	if perm := rootInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("fresh uploadRoot perm=%#o want 0700", perm)
	}
	paneInfo, err := os.Lstat(filepath.Join(freshRoot, "p1"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := paneInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("paneDir perm=%#o want 0700", perm)
	}
}

func TestDeadlinesAppliedViaResponseController(t *testing.T) {
	root := t.TempDir()
	h := NewHandler(root, 1024*1024, rootConfinedResolver(root))

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/blobs/upload", h.HandleUpload)
	mux.HandleFunc("/v1/blobs/read", h.HandleRead)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Exercise HandleUpload and HandleRead over a real net.Conn where ResponseController sets deadlines.
	upResp, err := srv.Client().Post(srv.URL+"/v1/blobs/upload?pane_id=net1&name=test.txt", "application/octet-stream", strings.NewReader("hello-net"))
	if err != nil {
		t.Fatalf("POST upload failed: %v", err)
	}
	defer upResp.Body.Close()
	if upResp.StatusCode != http.StatusOK {
		t.Fatalf("upload status=%d want 200", upResp.StatusCode)
	}
	var parsed struct {
		RemotePath string `json:"remote_path"`
	}
	if err := json.NewDecoder(upResp.Body).Decode(&parsed); err != nil {
		t.Fatalf("decode upload response: %v", err)
	}

	readResp, err := srv.Client().Get(srv.URL + "/v1/blobs/read?path=" + url.QueryEscape(parsed.RemotePath))
	if err != nil {
		t.Fatalf("GET read failed: %v", err)
	}
	defer readResp.Body.Close()
	if readResp.StatusCode != http.StatusOK {
		t.Fatalf("read status=%d want 200", readResp.StatusCode)
	}
}
