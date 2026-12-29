package hostsvc

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	defaultReadChunkBytes  = 256 * 1024
	maxReadChunkBytes      = 4 * 1024 * 1024
	defaultReadBinaryBytes = 4 * 1024 * 1024
	maxReadBinaryBytes     = 16 * 1024 * 1024
	maxPreviewTextBytes    = 512 * 1024
	maxPreviewBinaryBytes  = 4 * 1024 * 1024
	maxExecOutputBytes     = 2 * 1024 * 1024
	defaultExecTimeoutMs   = 12000
	maxExecTimeoutMs       = 60000
	defaultWorkspaceFiles  = 1500
	maxIndexedProjects     = 200
)

var ignoredDirNames = map[string]bool{
	".git":         true,
	"node_modules": true,
	"target":       true,
	"dist":         true,
	"build":        true,
	".hvigor":      true,
	"oh_modules":   true,
	".cxx":         true,
}

var indexSkipDirNames = map[string]bool{
	".git":         true,
	"node_modules": true,
	"target":       true,
	"dist":         true,
	"build":        true,
	".hvigor":      true,
	"oh_modules":   true,
	".cxx":         true,
	"Library":      true,
}

var mimeByExt = map[string]string{
	".png":  "image/png",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".webp": "image/webp",
	".gif":  "image/gif",
	".svg":  "image/svg+xml",
	".ico":  "image/x-icon",
	".pdf":  "application/pdf",
	".json": "application/json",
	".md":   "text/markdown",
	".ts":   "text/typescript",
	".tsx":  "text/typescript",
	".ets":  "text/typescript",
	".js":   "text/javascript",
	".mjs":  "text/javascript",
	".cjs":  "text/javascript",
	".py":   "text/x-python",
	".rs":   "text/x-rust",
	".go":   "text/x-go",
	".cpp":  "text/x-c++",
	".cc":   "text/x-c++",
	".c":    "text/x-c",
	".h":    "text/x-c++",
	".hpp":  "text/x-c++",
	".java": "text/x-java",
	".kt":   "text/x-kotlin",
	".swift": "text/x-swift",
	".yaml": "text/yaml",
	".yml":  "text/yaml",
	".toml": "text/plain",
	".xml":  "application/xml",
	".html": "text/html",
	".css":  "text/css",
	".sh":   "text/x-shellscript",
	".sql":  "text/x-sql",
	".bin":  "application/octet-stream",
	".zip":  "application/octet-stream",
	".tar":  "application/octet-stream",
	".gz":   "application/octet-stream",
	".wasm": "application/octet-stream",
}

var workspaceIconCandidates = []string{
	".herdr/icon.png",
	".herdr/icon.webp",
	".herdr/icon.svg",
	"AppScope/resources/base/media/foreground.webp",
	"AppScope/resources/base/media/foreground.png",
	"AppScope/resources/base/media/startIcon.webp",
	"AppScope/resources/base/media/app_icon.png",
	"AppScope/resources/base/media/icon.png",
	"assets/icon.png",
	"assets/icon.webp",
	"assets/icon.svg",
	"assets/logo.png",
	"assets/logo.svg",
	"public/favicon.png",
	"public/favicon.svg",
	"public/logo.png",
	"public/icon.png",
	"src/app/icon.png",
	"app/icon.png",
	"src-tauri/icons/128x128.png",
	"build/icon.png",
	"icon.png",
	"icon.svg",
	"logo.png",
	"app/src/main/res/mipmap-xxxhdpi/ic_launcher.png",
	"app/src/main/res/mipmap-xxhdpi/ic_launcher.png",
}

var defaultProjectRelRoots = []string{
	".t3/projects",
	"Documents/GitHub",
	"Projects",
	"projects",
	"code",
	"Code",
	"dev",
	"workspace",
	"Desktop",
}

var (
	reBranchAB     = regexp.MustCompile(`\+(\d+)\s+-(\d+)`)
	reDangerousCmd = regexp.MustCompile(`(?i)(^|[;&|(\s])(/usr/local/bin/|/usr/sbin/|/usr/bin/|/sbin/|/bin/)?(rm|sudo|su|dd|mkfs(\.[a-z0-9_]+)?|shutdown|reboot|halt|poweroff|curl|wget|kill|killall|pkill|chmod|chown|chgrp|mv|eval|exec|nc|ncat|ssh|scp|rsync|ftp|shred|truncate|unlink|tee|bash|zsh)(\s|$|[;&|)])`)
	reAgyModels    = regexp.MustCompile(`^agy\s+models(\s+2>/dev/null)?$`)
	reXdgProbe     = regexp.MustCompile(`^if\s+\[\s+-n\s+"\$XDG_DATA_HOME"\s+\]\s+&&\s+\[\s+-f\s+"\$XDG_DATA_HOME/([^"$` + "`" + `;|&<>\\]+)"\s+\];\s+then\s+echo\s+"\$XDG_DATA_HOME/([^"$` + "`" + `;|&<>\\]+)";\s+fi$`)
)

// Service provides sandboxed local host filesystem, Git, SQLite, and allowlisted read-only command operations.
type Service struct {
	homeDir          string
	allowedRoots     []string
	allowedRealRoots []string
}

// FileStatResult describes metadata for a path on the host.
type FileStatResult struct {
	Exists    bool   `json:"exists"`
	IsDir     bool   `json:"is_dir"`
	SizeBytes int64  `json:"size_bytes"`
	MtimeMs   int64  `json:"mtime_ms"`
	RealPath  string `json:"real_path"`
}

// DirEntry describes a directory entry or workspace file.
type DirEntry struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	IsDir     bool   `json:"is_dir"`
	SizeBytes int64  `json:"size_bytes"`
	MtimeMs   int64  `json:"mtime_ms"`
	Ignored   bool   `json:"ignored"`
}

// FileChunkResult holds a UTF-8-safe byte-offset chunk read from a file.
type FileChunkResult struct {
	Path           string `json:"path"`
	StartOffset    int64  `json:"start_offset"`
	NextOffset     int64  `json:"next_offset"`
	TotalSizeBytes int64  `json:"total_size_bytes"`
	EOF            bool   `json:"eof"`
	UTF8Text       string `json:"utf8_text"`
}

// ReadBinaryResult holds a base64-encoded binary file read.
type ReadBinaryResult struct {
	MimeType  string `json:"mime_type"`
	Base64    string `json:"base64"`
	SizeBytes int64  `json:"size_bytes"`
}

// WorkspaceFilePreview holds a workspace file preview (UTF-8 text or base64 binary).
type WorkspaceFilePreview struct {
	Path      string `json:"path"`
	MediaType string `json:"media_type"`
	Encoding  string `json:"encoding"` // "utf8" | "base64"
	Content   string `json:"content"`
	SizeBytes int64  `json:"size_bytes"`
	Truncated bool   `json:"truncated"`
}

// GitCommitInfo describes a recent Git commit summary.
type GitCommitInfo struct {
	Hash         string `json:"hash"`
	Message      string `json:"message"`
	Author       string `json:"author"`
	RelativeTime string `json:"relative_time"`
}

// GitStatusResult describes repository status and recent commits for a workspace.
type GitStatusResult struct {
	IsRepo    bool            `json:"is_repo"`
	Branch    string          `json:"branch"`
	Upstream  string          `json:"upstream"`
	Ahead     int             `json:"ahead"`
	Behind    int             `json:"behind"`
	Staged    []string        `json:"staged"`
	Unstaged  []string        `json:"unstaged"`
	Untracked []string        `json:"untracked"`
	Commits   []GitCommitInfo `json:"commits"`
}

// IndexedProject describes a discovered local project directory.
type IndexedProject struct {
	Name        string `json:"name"`
	Path        string `json:"path"`
	ParentLabel string `json:"parent_label"`
	IsGitRepo   bool   `json:"is_git_repo"`
}

// WorkspaceIconProbe describes detected tech stack and candidate icon for a workspace.
type WorkspaceIconProbe struct {
	Cwd         string `json:"cwd"`
	TechStack   string `json:"tech_stack"`
	IconRel     string `json:"icon_rel"`
	MtimeSec    int64  `json:"mtime_sec"`
	SkipTextSvg bool   `json:"skip_text_svg"`
}

func currentUserHomeDir() (string, error) {
	u, err := user.Current()
	if err != nil {
		return "", err
	}
	return u.HomeDir, nil
}

// NewService constructs a host Service sandboxed to homeDir, /tmp/herdr-uploads, and any extraAllowedRoots.
// If homeDir is empty and both os.UserHomeDir and os/user.Current fail, the service fails closed
// with homeDir="" and ResolveAllowedPath rejects all paths.
func NewService(homeDir string, extraAllowedRoots ...string) *Service {
	return newServiceWithResolvers(homeDir, extraAllowedRoots, os.UserHomeDir, currentUserHomeDir)
}

func newServiceWithResolvers(
	homeDir string,
	extraAllowedRoots []string,
	getEnvHome func() (string, error),
	getUserHome func() (string, error),
) *Service {
	home := strings.TrimSpace(homeDir)
	if home == "" {
		if getEnvHome != nil {
			if h, err := getEnvHome(); err == nil && strings.TrimSpace(h) != "" {
				home = strings.TrimSpace(h)
			}
		}
		if home == "" && getUserHome != nil {
			if h, err := getUserHome(); err == nil && strings.TrimSpace(h) != "" {
				home = strings.TrimSpace(h)
			}
		}
	}

	if home != "" {
		home = filepath.Clean(home)
		if abs, err := filepath.Abs(home); err == nil {
			home = filepath.Clean(abs)
		}
		if home == string(filepath.Separator) {
			// Refuse to sandbox to filesystem root; fail closed instead.
			home = ""
		}
	}

	if home == "" {
		return &Service{
			homeDir:          "",
			allowedRoots:     nil,
			allowedRealRoots: nil,
		}
	}

	rawRoots := make([]string, 0, 2+len(extraAllowedRoots))
	rawRoots = append(rawRoots, home, "/tmp/herdr-uploads")
	for _, extra := range extraAllowedRoots {
		trimmed := strings.TrimSpace(extra)
		if trimmed == "" {
			continue
		}
		cleaned := filepath.Clean(trimmed)
		if abs, err := filepath.Abs(cleaned); err == nil {
			cleaned = filepath.Clean(abs)
		}
		if cleaned == "" || cleaned == string(filepath.Separator) {
			continue
		}
		rawRoots = append(rawRoots, cleaned)
	}

	allowedRoots := make([]string, 0, len(rawRoots)*2)
	allowedRealRoots := make([]string, 0, len(rawRoots)*2)

	addUnique := func(dst *[]string, p string) {
		p = filepath.Clean(p)
		if p == "" || p == string(filepath.Separator) {
			return
		}
		for _, existing := range *dst {
			if existing == p {
				return
			}
		}
		*dst = append(*dst, p)
	}

	for _, r := range rawRoots {
		addUnique(&allowedRoots, r)
		realR := evalSymlinksPrefix(r)
		addUnique(&allowedRealRoots, realR)
		if realR != r {
			addUnique(&allowedRoots, realR)
		}
	}

	return &Service{
		homeDir:          home,
		allowedRoots:     allowedRoots,
		allowedRealRoots: allowedRealRoots,
	}
}

// HomeDir returns the cleaned home directory configured for this service.
func (s *Service) HomeDir() string {
	return s.homeDir
}

// ResolveAllowedPath expands ~, cleans the path, and enforces that both the cleaned path and its
// symlink-resolved target stay within configured allowed roots. Fails closed if homeDir is unset.
func (s *Service) ResolveAllowedPath(rawPath string) (string, error) {
	if s.homeDir == "" || len(s.allowedRoots) == 0 || len(s.allowedRealRoots) == 0 {
		return "", errors.New("sandbox home directory is not configured")
	}
	p := strings.TrimSpace(rawPath)
	if p == "" {
		return "", errors.New("path is empty")
	}
	if strings.ContainsRune(p, 0) {
		return "", errors.New("path contains null byte")
	}

	if p == "~" {
		p = s.homeDir
	} else if strings.HasPrefix(p, "~/") {
		p = filepath.Join(s.homeDir, p[2:])
	} else if strings.HasPrefix(p, "~") {
		return "", fmt.Errorf("path %q: tilde expansion for other users is not allowed", rawPath)
	}

	if !filepath.IsAbs(p) {
		return "", fmt.Errorf("path %q must be absolute or start with ~", rawPath)
	}

	cleaned := filepath.Clean(p)
	if !isWithinAnyRoot(cleaned, s.allowedRoots) {
		return "", fmt.Errorf("path %q is outside allowed roots", rawPath)
	}

	realCandidate := evalSymlinksPrefix(cleaned)
	if !isWithinAnyRoot(realCandidate, s.allowedRealRoots) {
		return "", fmt.Errorf("resolved path %q escapes allowed roots", rawPath)
	}

	return cleaned, nil
}

// Stat returns file metadata for an allowed path. Non-existent paths return Exists: false with nil error.
func (s *Service) Stat(rawPath string) (*FileStatResult, error) {
	resolved, err := s.ResolveAllowedPath(rawPath)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if os.IsNotExist(err) {
			return &FileStatResult{
				Exists:   false,
				RealPath: resolved,
			}, nil
		}
		return nil, err
	}
	realPath := resolved
	if rp, err := filepath.EvalSymlinks(resolved); err == nil {
		realPath = rp
	}
	return &FileStatResult{
		Exists:    true,
		IsDir:     info.IsDir(),
		SizeBytes: info.Size(),
		MtimeMs:   info.ModTime().UnixMilli(),
		RealPath:  realPath,
	}, nil
}

// ListDir lists direct entries in an allowed directory, sorted directories-first then by name.
func (s *Service) ListDir(rawPath string) ([]DirEntry, error) {
	resolved, err := s.ResolveAllowedPath(rawPath)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(resolved)
	if err != nil {
		return nil, err
	}
	out := make([]DirEntry, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		full := filepath.Join(resolved, name)
		info, ierr := entry.Info()
		if entry.Type()&os.ModeSymlink != 0 {
			if st, serr := os.Stat(full); serr == nil {
				info = st
				ierr = nil
			}
		}
		var isDir bool
		var size int64
		var mtimeMs int64
		if ierr == nil && info != nil {
			isDir = info.IsDir()
			size = info.Size()
			mtimeMs = info.ModTime().UnixMilli()
		} else {
			isDir = entry.IsDir()
		}
		out = append(out, DirEntry{
			Name:      name,
			Path:      full,
			IsDir:     isDir,
			SizeBytes: size,
			MtimeMs:   mtimeMs,
			Ignored:   ignoredDirNames[name],
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IsDir != out[j].IsDir {
			return out[i].IsDir
		}
		li := strings.ToLower(out[i].Name)
		lj := strings.ToLower(out[j].Name)
		if li != lj {
			return li < lj
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// ReadChunk reads a byte-offset chunk from a file with optional newline alignment and guaranteed UTF-8 safety.
func (s *Service) ReadChunk(rawPath string, offsetBytes int64, maxBytes int, alignToNewline bool) (*FileChunkResult, error) {
	resolved, err := s.ResolveAllowedPath(rawPath)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("path %q is a directory", rawPath)
	}

	totalSize := info.Size()
	if offsetBytes < 0 {
		offsetBytes = 0
	}
	if maxBytes <= 0 {
		maxBytes = defaultReadChunkBytes
	}
	if maxBytes < utf8.UTFMax {
		maxBytes = utf8.UTFMax
	}
	if maxBytes > maxReadChunkBytes {
		maxBytes = maxReadChunkBytes
	}

	if offsetBytes >= totalSize {
		return &FileChunkResult{
			Path:           resolved,
			StartOffset:    offsetBytes,
			NextOffset:     offsetBytes,
			TotalSizeBytes: totalSize,
			EOF:            true,
			UTF8Text:       "",
		}, nil
	}

	buf := make([]byte, maxBytes)
	n, readErr := f.ReadAt(buf, offsetBytes)
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return nil, readErr
	}

	emitted := buf[:n]
	reachedEOF := errors.Is(readErr, io.EOF) || (offsetBytes+int64(n) >= totalSize)

	if alignToNewline && !reachedEOF && len(emitted) > 0 {
		if lastNL := bytes.LastIndexByte(emitted, '\n'); lastNL >= 0 {
			emitted = emitted[:lastNL+1]
		}
	}

	if !reachedEOF {
		emitted = trimIncompleteTrailingUTF8(emitted)
	}
	nextOffset := offsetBytes + int64(len(emitted))
	eof := nextOffset >= totalSize

	return &FileChunkResult{
		Path:           resolved,
		StartOffset:    offsetBytes,
		NextOffset:     nextOffset,
		TotalSizeBytes: totalSize,
		EOF:            eof,
		UTF8Text:       string(emitted),
	}, nil
}

// ReadBinary reads a file up to maxBytes (capped at 16 MiB) and returns it base64-encoded with a detected MIME type.
// Returns an explicit error if the file exceeds the allowed maximum size.
func (s *Service) ReadBinary(rawPath string, maxBytes int) (*ReadBinaryResult, error) {
	resolved, err := s.ResolveAllowedPath(rawPath)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("path %q is a directory", rawPath)
	}

	if maxBytes <= 0 {
		maxBytes = defaultReadBinaryBytes
	}
	if maxBytes > maxReadBinaryBytes {
		maxBytes = maxReadBinaryBytes
	}
	if info.Size() > int64(maxBytes) {
		return nil, fmt.Errorf("file size %d exceeds maximum allowed %d bytes", info.Size(), maxBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > int64(maxBytes) {
		return nil, fmt.Errorf("file size exceeds maximum allowed %d bytes", maxBytes)
	}

	mimeType := detectBinaryMimeType(resolved, data)
	return &ReadBinaryResult{
		MimeType:  mimeType,
		Base64:    base64.StdEncoding.EncodeToString(data),
		SizeBytes: int64(len(data)),
	}, nil
}

// Mkdir creates an allowed directory (including missing parents) and returns the cleaned path.
func (s *Service) Mkdir(rawPath string) (string, error) {
	resolved, err := s.ResolveAllowedPath(rawPath)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(resolved, 0o755); err != nil {
		return "", err
	}
	return resolved, nil
}

// ListWorkspaceFiles lists tracked/unignored files inside a workspace directory.
func (s *Service) ListWorkspaceFiles(ctx context.Context, cwd string, maxFiles int) ([]DirEntry, error) {
	resolvedCwd, err := s.ResolveAllowedPath(cwd)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(resolvedCwd)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("workspace %q is not a directory", cwd)
	}
	if maxFiles <= 0 {
		maxFiles = defaultWorkspaceFiles
	}

	runCtx, cancel := withDefaultTimeout(ctx, 12*time.Second)
	defer cancel()

	// Prefer git ls-files when inside a Git repository.
	if isGitWorkTree(runCtx, resolvedCwd) {
		out, err := runCommandCapped(runCtx, resolvedCwd, maxExecOutputBytes, "git", "ls-files", "--cached", "--others", "--exclude-standard", "-z")
		if err == nil {
			parts := bytes.Split(out, []byte{0})
			entries := make([]DirEntry, 0, min(len(parts), maxFiles))
			seen := make(map[string]struct{}, min(len(parts), maxFiles))
			for _, raw := range parts {
				if len(entries) >= maxFiles {
					break
				}
				rel := strings.TrimSpace(string(raw))
				if rel == "" {
					continue
				}
				rel = filepath.ToSlash(rel)
				if _, dup := seen[rel]; dup {
					continue
				}
				seen[rel] = struct{}{}
				full := filepath.Join(resolvedCwd, filepath.FromSlash(rel))
				info, serr := os.Stat(full)
				if serr != nil || info.IsDir() {
					continue
				}
				entries = append(entries, DirEntry{
					Name:      filepath.Base(rel),
					Path:      rel,
					IsDir:     false,
					SizeBytes: info.Size(),
					MtimeMs:   info.ModTime().UnixMilli(),
					Ignored:   false,
				})
			}
			sort.Slice(entries, func(i, j int) bool {
				return entries[i].Path < entries[j].Path
			})
			return entries, nil
		}
	}

	// Fallback: bounded filesystem walk.
	entries := make([]DirEntry, 0, min(256, maxFiles))
	const maxWalkDepth = 4
	err = filepath.WalkDir(resolvedCwd, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		if path == resolvedCwd {
			return nil
		}
		rel, rerr := filepath.Rel(resolvedCwd, path)
		if rerr != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		depth := strings.Count(relSlash, "/") + 1
		if d.IsDir() {
			if ignoredDirNames[d.Name()] || depth >= maxWalkDepth {
				return filepath.SkipDir
			}
			return nil
		}
		if len(entries) >= maxFiles {
			return filepath.SkipAll
		}
		info, ierr := d.Info()
		var size int64
		var mtimeMs int64
		if ierr == nil && info != nil {
			size = info.Size()
			mtimeMs = info.ModTime().UnixMilli()
		}
		entries = append(entries, DirEntry{
			Name:      d.Name(),
			Path:      relSlash,
			IsDir:     false,
			SizeBytes: size,
			MtimeMs:   mtimeMs,
			Ignored:   false,
		})
		return nil
	})
	if err != nil && !errors.Is(err, filepath.SkipAll) && runCtx.Err() != nil {
		return nil, runCtx.Err()
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Path < entries[j].Path
	})
	return entries, nil
}

// ReadWorkspaceFile reads a file relative to a workspace directory for preview (UTF-8 or base64).
func (s *Service) ReadWorkspaceFile(cwd, relPath string) (*WorkspaceFilePreview, error) {
	resolvedCwd, err := s.ResolveAllowedPath(cwd)
	if err != nil {
		return nil, err
	}
	trimmedRel := strings.TrimSpace(relPath)
	trimmedRel = strings.TrimLeft(trimmedRel, "/")
	if trimmedRel == "" {
		return nil, errors.New("relative path is empty")
	}
	if strings.ContainsRune(trimmedRel, 0) {
		return nil, errors.New("relative path contains null byte")
	}
	cleanRel := filepath.Clean(trimmedRel)
	if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) || filepath.IsAbs(cleanRel) {
		return nil, fmt.Errorf("relative path %q escapes workspace", relPath)
	}

	fullPath := filepath.Join(resolvedCwd, cleanRel)
	resolvedFile, err := s.ResolveAllowedPath(fullPath)
	if err != nil {
		return nil, err
	}

	// Ensure symlinked file cannot escape the workspace root.
	realCwd := evalSymlinksPrefix(resolvedCwd)
	realFile := evalSymlinksPrefix(resolvedFile)
	if !isWithinRoot(realFile, realCwd) {
		return nil, fmt.Errorf("relative path %q resolves outside workspace", relPath)
	}

	info, err := os.Stat(resolvedFile)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("path %q is a directory", relPath)
	}

	slashRel := filepath.ToSlash(cleanRel)
	mediaType := detectMimeType(slashRel)

	if isBinaryMime(mediaType) {
		bin, err := s.ReadBinary(resolvedFile, maxPreviewBinaryBytes)
		if err != nil {
			return nil, err
		}
		return &WorkspaceFilePreview{
			Path:      slashRel,
			MediaType: mediaType,
			Encoding:  "base64",
			Content:   bin.Base64,
			SizeBytes: info.Size(),
			Truncated: info.Size() > bin.SizeBytes,
		}, nil
	}

	chunk, err := s.ReadChunk(resolvedFile, 0, maxPreviewTextBytes, false)
	if err != nil {
		return nil, err
	}
	return &WorkspaceFilePreview{
		Path:      slashRel,
		MediaType: mediaType,
		Encoding:  "utf8",
		Content:   chunk.UTF8Text,
		SizeBytes: chunk.TotalSizeBytes,
		Truncated: !chunk.EOF && chunk.TotalSizeBytes > chunk.NextOffset,
	}, nil
}

// GitStatus returns Git branch, ahead/behind, changed files, and recent commits for cwd.
func (s *Service) GitStatus(ctx context.Context, cwd string) (*GitStatusResult, error) {
	resolvedCwd, err := s.ResolveAllowedPath(cwd)
	if err != nil {
		return nil, err
	}

	res := &GitStatusResult{
		Staged:    []string{},
		Unstaged:  []string{},
		Untracked: []string{},
		Commits:   []GitCommitInfo{},
	}

	runCtx, cancel := withDefaultTimeout(ctx, 12*time.Second)
	defer cancel()

	if !isGitWorkTree(runCtx, resolvedCwd) {
		return res, nil
	}
	res.IsRepo = true

	statusOut, err := runCommandCapped(runCtx, resolvedCwd, 512*1024, "git", "-c", "core.quotepath=false", "status", "--porcelain=v2", "--branch")
	if err == nil {
		for _, line := range strings.Split(string(statusOut), "\n") {
			line = strings.TrimRight(line, "\r")
			switch {
			case strings.HasPrefix(line, "# branch.head "):
				res.Branch = strings.TrimSpace(line[len("# branch.head "):])
			case strings.HasPrefix(line, "# branch.upstream "):
				res.Upstream = strings.TrimSpace(line[len("# branch.upstream "):])
			case strings.HasPrefix(line, "# branch.ab "):
				if m := reBranchAB.FindStringSubmatch(line); len(m) == 3 {
					res.Ahead, _ = strconv.Atoi(m[1])
					res.Behind, _ = strconv.Atoi(m[2])
				}
			case strings.HasPrefix(line, "? "):
				p := strings.TrimSpace(line[2:])
				if p != "" {
					res.Untracked = append(res.Untracked, p)
				}
			case strings.HasPrefix(line, "1 "):
				parts := strings.SplitN(line, " ", 9)
				if len(parts) == 9 && len(parts[1]) >= 2 {
					xy := parts[1]
					p := parts[8]
					if xy[0] != '.' {
						res.Staged = append(res.Staged, p)
					}
					if xy[1] != '.' {
						res.Unstaged = append(res.Unstaged, p)
					}
				}
			case strings.HasPrefix(line, "2 "):
				parts := strings.SplitN(line, " ", 10)
				if len(parts) == 10 && len(parts[1]) >= 2 {
					xy := parts[1]
					p := strings.SplitN(parts[9], "\t", 2)[0]
					if xy[0] != '.' {
						res.Staged = append(res.Staged, p)
					}
					if xy[1] != '.' {
						res.Unstaged = append(res.Unstaged, p)
					}
				}
			case strings.HasPrefix(line, "u "):
				parts := strings.SplitN(line, " ", 11)
				if len(parts) == 11 {
					res.Unstaged = append(res.Unstaged, parts[10])
				}
			}
		}
	}

	logOut, err := runCommandCapped(runCtx, resolvedCwd, 256*1024, "git", "log", "-n", "10", "--format=%h%x1f%s%x1f%an%x1f%ar")
	if err == nil {
		for _, line := range strings.Split(string(logOut), "\n") {
			line = strings.TrimRight(line, "\r")
			if strings.TrimSpace(line) == "" {
				continue
			}
			cols := strings.Split(line, "\x1f")
			if len(cols) >= 4 {
				res.Commits = append(res.Commits, GitCommitInfo{
					Hash:         cols[0],
					Message:      cols[1],
					Author:       cols[2],
					RelativeTime: cols[3],
				})
			}
		}
	}

	return res, nil
}

// GitDiff returns unified diff output for cwd (optionally filtered to filePath).
func (s *Service) GitDiff(ctx context.Context, cwd, filePath string) (string, error) {
	resolvedCwd, err := s.ResolveAllowedPath(cwd)
	if err != nil {
		return "", err
	}

	runCtx, cancel := withDefaultTimeout(ctx, 15*time.Second)
	defer cancel()

	if !isGitWorkTree(runCtx, resolvedCwd) {
		return "", nil
	}

	argsHead := []string{"-c", "core.quotepath=false", "diff", "HEAD", "--no-color", "--unified=3"}
	argsWork := []string{"-c", "core.quotepath=false", "diff", "--no-color", "--unified=3"}
	trimmedFile := strings.TrimSpace(filePath)
	if trimmedFile != "" {
		cleanFile := filepath.Clean(strings.TrimLeft(trimmedFile, "/"))
		if cleanFile == ".." || strings.HasPrefix(cleanFile, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("invalid diff file path %q", filePath)
		}
		argsHead = append(argsHead, "--", cleanFile)
		argsWork = append(argsWork, "--", cleanFile)
	}

	out, err := runCommandCapped(runCtx, resolvedCwd, maxExecOutputBytes, "git", argsHead...)
	if err != nil {
		// Unborn HEAD (no commits yet): fall back to working tree diff.
		out, err = runCommandCapped(runCtx, resolvedCwd, maxExecOutputBytes, "git", argsWork...)
		if err != nil {
			return "", err
		}
	}
	return string(out), nil
}

// IndexProjects scans root directories (up to maxDepth) and discovers local project folders and Git repositories.
func (s *Service) IndexProjects(ctx context.Context, roots []string, maxDepth int) ([]IndexedProject, error) {
	if maxDepth <= 0 {
		maxDepth = 1
	}
	if maxDepth > 4 {
		maxDepth = 4
	}

	scanRoots := roots
	if len(scanRoots) == 0 {
		scanRoots = make([]string, 0, len(defaultProjectRelRoots))
		for _, rel := range defaultProjectRelRoots {
			scanRoots = append(scanRoots, filepath.Join(s.homeDir, rel))
		}
	}

	out := make([]IndexedProject, 0, 32)
	seen := make(map[string]struct{}, 64)

	var scanDir func(dir string, depth int) bool
	scanDir = func(dir string, depth int) bool {
		if ctx.Err() != nil || len(out) >= maxIndexedProjects {
			return false
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return false
		}
		foundGitChild := false
		for _, entry := range entries {
			if ctx.Err() != nil || len(out) >= maxIndexedProjects {
				break
			}
			if !entry.IsDir() {
				continue
			}
			name := entry.Name()
			if indexSkipDirNames[name] || strings.HasPrefix(name, ".") {
				continue
			}
			full := filepath.Clean(filepath.Join(dir, name))
			if _, dup := seen[full]; dup {
				continue
			}

			isRepo := pathExists(filepath.Join(full, ".git"))
			if isRepo {
				seen[full] = struct{}{}
				out = append(out, IndexedProject{
					Name:        name,
					Path:        full,
					ParentLabel: s.formatParentLabel(filepath.Dir(full)),
					IsGitRepo:   true,
				})
				foundGitChild = true
				continue
			}

			nestedFoundGit := false
			if depth < maxDepth {
				nestedFoundGit = scanDir(full, depth+1)
				if nestedFoundGit {
					foundGitChild = true
				}
			}

			if depth == 1 && !nestedFoundGit {
				seen[full] = struct{}{}
				out = append(out, IndexedProject{
					Name:        name,
					Path:        full,
					ParentLabel: s.formatParentLabel(filepath.Dir(full)),
					IsGitRepo:   false,
				})
			}
		}
		return foundGitChild
	}

	seenRoots := make(map[string]struct{}, len(scanRoots))
	for _, r := range scanRoots {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		resolved, err := s.ResolveAllowedPath(r)
		if err != nil {
			continue
		}
		if _, dup := seenRoots[resolved]; dup {
			continue
		}
		seenRoots[resolved] = struct{}{}
		info, err := os.Stat(resolved)
		if err != nil || !info.IsDir() {
			continue
		}
		scanDir(resolved, 1)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].IsGitRepo != out[j].IsGitRepo {
			return out[i].IsGitRepo
		}
		li := strings.ToLower(out[i].Name)
		lj := strings.ToLower(out[j].Name)
		if li != lj {
			return li < lj
		}
		return out[i].Name < out[j].Name
	})

	return out, nil
}

// ProbeWorkspaceIcons detects tech stack, candidate icon file, mtime, and text-only SVG flag for each workspace cwd.
func (s *Service) ProbeWorkspaceIcons(cwds []string) ([]WorkspaceIconProbe, error) {
	out := make([]WorkspaceIconProbe, 0, len(cwds))
	seen := make(map[string]struct{}, len(cwds))

	for _, rawCwd := range cwds {
		resolved, err := s.ResolveAllowedPath(rawCwd)
		if err != nil {
			continue
		}
		if _, dup := seen[resolved]; dup {
			continue
		}
		seen[resolved] = struct{}{}

		st, err := os.Stat(resolved)
		if err != nil || !st.IsDir() {
			continue
		}

		techStack := detectTechStack(resolved)
		iconRel := ""
		var mtimeSec int64
		skipTextSvg := false

		for _, rel := range workspaceIconCandidates {
			candidate := filepath.Join(resolved, filepath.FromSlash(rel))
			info, ferr := os.Stat(candidate)
			if ferr == nil && !info.IsDir() {
				iconRel = rel
				mtimeSec = info.ModTime().Unix()
				if strings.HasSuffix(strings.ToLower(rel), ".svg") {
					skipTextSvg = isTextOnlySVG(candidate)
				}
				break
			}
		}

		out = append(out, WorkspaceIconProbe{
			Cwd:         resolved,
			TechStack:   techStack,
			IconRel:     iconRel,
			MtimeSec:    mtimeSec,
			SkipTextSvg: skipTextSvg,
		})
	}

	return out, nil
}

// SqliteQuery executes a read-only SQL query against an allowed .db/.sqlite file and returns JSON rows.
func (s *Service) SqliteQuery(ctx context.Context, dbPath, sqlQuery string) (string, error) {
	resolved, err := s.ResolveAllowedPath(dbPath)
	if err != nil {
		return "", err
	}
	ext := strings.ToLower(filepath.Ext(resolved))
	if ext != ".db" && ext != ".sqlite" && ext != ".sqlite3" {
		return "", fmt.Errorf("database path %q must have .db or .sqlite extension", dbPath)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("database path %q is a directory", dbPath)
	}

	query := strings.TrimSpace(sqlQuery)
	if query == "" {
		return "", errors.New("sql query is empty")
	}
	if err := validateReadOnlySQL(query); err != nil {
		return "", err
	}

	runCtx, cancel := withDefaultTimeout(ctx, 5*time.Second)
	defer cancel()

	out, err := runCommandCapped(runCtx, "", maxExecOutputBytes, "sqlite3", "-readonly", "-cmd", ".timeout 2000", "-json", resolved, query)
	if err != nil {
		return "", err
	}
	trimmedOut := strings.TrimSpace(string(out))
	if trimmedOut == "" {
		return "[]", nil
	}
	return trimmedOut, nil
}

// ExecReadOnlyAllowlisted parses and executes strictly allowlisted read-only command patterns
// used by Molly Herdr without ever invoking a shell (/bin/sh).
func (s *Service) ExecReadOnlyAllowlisted(ctx context.Context, command string, timeoutMs int) (string, error) {
	trimmed := strings.TrimSpace(command)
	parsed, err := s.parseAllowlistedCommand(trimmed)
	if err != nil {
		return "", err
	}

	if timeoutMs <= 0 {
		timeoutMs = defaultExecTimeoutMs
	}
	if timeoutMs > maxExecTimeoutMs {
		timeoutMs = maxExecTimeoutMs
	}

	runCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	switch parsed.kind {
	case cmdKindXdgProbe:
		xdg := strings.TrimSpace(os.Getenv("XDG_DATA_HOME"))
		if xdg == "" {
			return "", nil
		}
		candidate := filepath.Join(xdg, filepath.FromSlash(parsed.xdgRelPath))
		resolved, rerr := s.ResolveAllowedPath(candidate)
		if rerr != nil {
			return "", nil
		}
		info, serr := os.Stat(resolved)
		if serr != nil || info.IsDir() {
			return "", nil
		}
		return resolved + "\n", nil

	case cmdKindIconProbe:
		probes, perr := s.ProbeWorkspaceIcons(parsed.dirs)
		if perr != nil {
			return "", perr
		}
		var b strings.Builder
		for _, p := range probes {
			fmt.Fprintf(&b, "%s\t%s\t%s\t%d\n", p.Cwd, p.TechStack, p.IconRel, p.MtimeSec)
		}
		return b.String(), nil

	case cmdKindIndexProbe:
		projects, ierr := s.IndexProjects(runCtx, parsed.dirs, 1)
		if ierr != nil {
			return "", ierr
		}
		limit := len(projects)
		if parsed.indexLimit > 0 && parsed.indexLimit < limit {
			limit = parsed.indexLimit
		}
		var b strings.Builder
		for _, p := range projects[:limit] {
			flag := "0"
			if p.IsGitRepo {
				flag = "1"
			}
			fmt.Fprintf(&b, "%s\t%s\n", flag, p.Path)
		}
		return b.String(), nil

	case cmdKindMkdir:
		created, merr := s.Mkdir(parsed.mkdirTarget)
		if merr != nil {
			return "", merr
		}
		if parsed.mkdirEcho {
			return created, nil
		}
		return "", nil

	case cmdKindSqlite:
		return s.SqliteQuery(runCtx, parsed.sqliteDBPath, parsed.sqliteQuery)

	case cmdKindAgyModels:
		out, aerr := runCommandCapped(runCtx, s.homeDir, maxExecOutputBytes, "agy", "models")
		if aerr != nil {
			return "", aerr
		}
		return string(out), nil

	case cmdKindFind:
		out, ferr := runCommandCappedOpts(runCtx, s.homeDir, maxExecOutputBytes, true, "find", parsed.findArgs...)
		if ferr != nil {
			if runCtx.Err() != nil {
				return "", runCtx.Err()
			}
			var exitErr *exec.ExitError
			if parsed.hadDevNull && len(parsed.pipeStages) > 0 && errors.As(ferr, &exitErr) && exitErr.ExitCode() == 1 {
				out = nil
			} else {
				return "", ferr
			}
		}
		return applyPipeStages(string(out), parsed.pipeStages), nil

	default:
		return "", errors.New("permission denied: command is not in read-only allowlist")
	}
}

// --- Security & Command Parsing Helpers (Zero-Shell) ---

type allowlistedCmdKind int

const (
	cmdKindUnknown allowlistedCmdKind = iota
	cmdKindXdgProbe
	cmdKindIconProbe
	cmdKindIndexProbe
	cmdKindMkdir
	cmdKindSqlite
	cmdKindAgyModels
	cmdKindFind
)

type pipeStageKind int

const (
	pipeSort pipeStageKind = iota
	pipeHead
	pipeTail
	pipeWc
)

type pipeStage struct {
	kind       pipeStageKind
	reverse    bool
	unique     bool
	foldCase   bool
	numeric    bool
	count      int
	wcLines    bool
	wcWords    bool
	wcBytes    bool
}

type parsedAllowlistedCmd struct {
	kind         allowlistedCmdKind
	xdgRelPath   string
	dirs         []string
	indexLimit   int
	mkdirTarget  string
	mkdirEcho    bool
	sqliteDBPath string
	sqliteQuery  string
	findArgs     []string
	hadDevNull   bool
	pipeStages   []pipeStage
}

func (s *Service) validateAllowlistedCommand(cmd string) error {
	_, err := s.parseAllowlistedCommand(strings.TrimSpace(cmd))
	return err
}

func (s *Service) parseAllowlistedCommand(cmd string) (*parsedAllowlistedCmd, error) {
	if cmd == "" {
		return nil, errors.New("permission denied: command is empty")
	}
	if len(cmd) > 32*1024 {
		return nil, errors.New("permission denied: command exceeds maximum length")
	}
	if strings.ContainsRune(cmd, 0) || strings.ContainsAny(cmd, "\r\n") {
		return nil, errors.New("permission denied: command contains disallowed control characters")
	}
	if strings.ContainsRune(cmd, '`') {
		return nil, errors.New("permission denied: backtick command substitution is not allowed")
	}

	// Match strict allowlisted patterns used by Molly Herdr — NEVER executed via a shell.
	switch {
	case reAgyModels.MatchString(cmd):
		return &parsedAllowlistedCmd{kind: cmdKindAgyModels}, nil

	case strings.HasPrefix(cmd, "find "):
		return s.parseFindCommand(cmd)

	case strings.HasPrefix(cmd, "sqlite3 "):
		return s.parseSqliteCommand(cmd)

	case strings.HasPrefix(cmd, `if [ -n "$XDG_DATA_HOME" ]`):
		return parseXdgProbeCommand(cmd)

	case strings.HasPrefix(cmd, "mkdir -p "):
		return s.parseMkdirCommand(cmd)

	case strings.HasPrefix(cmd, "for dir in "):
		return parseIconProbeCommand(cmd)

	case strings.HasPrefix(cmd, "c=0; for root in ") || strings.HasPrefix(cmd, "for root in "):
		return parseIndexProbeCommand(cmd)

	default:
		return nil, errors.New("permission denied: command is not in read-only allowlist")
	}
}

func parseXdgProbeCommand(cmd string) (*parsedAllowlistedCmd, error) {
	m := reXdgProbe.FindStringSubmatch(cmd)
	if len(m) != 3 || m[1] != m[2] {
		return nil, errors.New("permission denied: invalid XDG_DATA_HOME probe syntax")
	}
	rel := filepath.ToSlash(filepath.Clean(m[1]))
	if rel == "." || rel == ".." || strings.HasPrefix(rel, "../") || strings.HasPrefix(rel, "/") {
		return nil, errors.New("permission denied: invalid XDG_DATA_HOME relative path")
	}
	return &parsedAllowlistedCmd{
		kind:       cmdKindXdgProbe,
		xdgRelPath: rel,
	}, nil
}

func parseIconProbeCommand(cmd string) (*parsedAllowlistedCmd, error) {
	if !strings.HasSuffix(cmd, "; done") {
		return nil, errors.New("permission denied: icon probe loop must end with '; done'")
	}

	rest := cmd[len("for dir in "):]
	idx := indexUnquoted(rest, "; do ")
	if idx < 0 {
		return nil, errors.New("permission denied: malformed icon probe header")
	}
	dirListRaw := strings.TrimSpace(rest[:idx])
	body := rest[idx+len("; do "):]

	if reDangerousCmd.MatchString(body) {
		return nil, errors.New("permission denied: command matches denied destructive or privileged pattern")
	}
	if err := validateDollarSubshells(body); err != nil {
		return nil, fmt.Errorf("permission denied: %w", err)
	}
	withoutDevNull := strings.ReplaceAll(body, "2>/dev/null", "")
	withoutDevNull = strings.ReplaceAll(withoutDevNull, ">/dev/null", "")
	if containsUnquotedAny(withoutDevNull, ">", "<") {
		return nil, errors.New("permission denied: redirection is not allowed in icon probe")
	}
	if !strings.Contains(body, `printf '%s\t%s\t%s\t%s\n' "$dir" "$st" "$ic" "$mt"`) {
		return nil, errors.New("permission denied: invalid icon probe format")
	}

	dirs, err := tokenizeShellWords(dirListRaw)
	if err != nil || len(dirs) == 0 {
		return nil, errors.New("permission denied: invalid directory arguments in icon probe")
	}
	return &parsedAllowlistedCmd{
		kind: cmdKindIconProbe,
		dirs: dirs,
	}, nil
}

func parseIndexProbeCommand(cmd string) (*parsedAllowlistedCmd, error) {
	if !strings.HasSuffix(cmd, "; done") {
		return nil, errors.New("permission denied: index probe loop must end with '; done'")
	}

	var rest string
	if strings.HasPrefix(cmd, "c=0; for root in ") {
		rest = cmd[len("c=0; for root in "):]
	} else {
		rest = cmd[len("for root in "):]
	}
	idx := indexUnquoted(rest, "; do ")
	if idx < 0 {
		return nil, errors.New("permission denied: malformed index probe header")
	}
	rootListRaw := strings.TrimSpace(rest[:idx])
	body := rest[idx+len("; do "):]

	if reDangerousCmd.MatchString(body) {
		return nil, errors.New("permission denied: command matches denied destructive or privileged pattern")
	}
	if err := validateDollarSubshells(body); err != nil {
		return nil, fmt.Errorf("permission denied: %w", err)
	}
	withoutDevNull := strings.ReplaceAll(body, "2>/dev/null", "")
	withoutDevNull = strings.ReplaceAll(withoutDevNull, ">/dev/null", "")
	if containsUnquotedAny(withoutDevNull, ">", "<") {
		return nil, errors.New("permission denied: redirection is not allowed in index probe")
	}
	if !strings.Contains(body, `printf '1\t%s\n'`) && !strings.Contains(body, `printf '0\t%s\n'`) {
		return nil, errors.New("permission denied: invalid index probe format")
	}

	roots, err := tokenizeShellWords(rootListRaw)
	if err != nil || len(roots) == 0 {
		return nil, errors.New("permission denied: invalid root arguments in index probe")
	}
	limit := 0
	if strings.Contains(body, `"-ge 90"`) || strings.Contains(body, `-ge 90`) {
		limit = 90
	}
	return &parsedAllowlistedCmd{
		kind:       cmdKindIndexProbe,
		dirs:       roots,
		indexLimit: limit,
	}, nil
}

func (s *Service) parseMkdirCommand(cmd string) (*parsedAllowlistedCmd, error) {
	if containsUnquotedAny(cmd, ";", "|", "||", ">", "<") {
		return nil, errors.New("permission denied: mkdir command contains disallowed shell operators")
	}
	parts := splitUnquotedDoubleAmp(cmd)
	if len(parts) > 2 {
		return nil, errors.New("permission denied: mkdir command has too many chained stages")
	}

	mkTokens, err := tokenizeShellWords(parts[0])
	if err != nil {
		return nil, fmt.Errorf("permission denied: invalid mkdir arguments: %w", err)
	}
	var targetPath string
	switch {
	case len(mkTokens) == 4 && mkTokens[0] == "mkdir" && mkTokens[1] == "-p" && mkTokens[2] == "--":
		targetPath = mkTokens[3]
	case len(mkTokens) == 3 && mkTokens[0] == "mkdir" && mkTokens[1] == "-p" && !strings.HasPrefix(mkTokens[2], "-"):
		targetPath = mkTokens[2]
	default:
		return nil, errors.New("permission denied: mkdir must be of form 'mkdir -p [--] <path>'")
	}

	resolved, err := s.ResolveAllowedPath(targetPath)
	if err != nil {
		return nil, fmt.Errorf("permission denied: mkdir target not allowed: %w", err)
	}

	echo := false
	if len(parts) == 2 {
		pTokens, perr := tokenizeShellWords(parts[1])
		if perr != nil || len(pTokens) != 3 || pTokens[0] != "printf" || pTokens[1] != "%s" {
			return nil, errors.New("permission denied: only \"printf '%s' <path>\" may follow mkdir -p")
		}
		echoResolved, err := s.ResolveAllowedPath(pTokens[2])
		if err != nil || echoResolved != resolved {
			return nil, errors.New("permission denied: printf argument must match mkdir target")
		}
		echo = true
	}

	return &parsedAllowlistedCmd{
		kind:        cmdKindMkdir,
		mkdirTarget: resolved,
		mkdirEcho:   echo,
	}, nil
}

func (s *Service) parseSqliteCommand(cmd string) (*parsedAllowlistedCmd, error) {
	if containsUnquotedAny(cmd, ";", "&&", "||", "|") {
		return nil, errors.New("permission denied: sqlite3 command cannot chain shell operators")
	}
	body, _ := stripTrailingDevNull(cmd)
	if containsUnquotedAny(body, ">", "<") {
		return nil, errors.New("permission denied: redirection is not allowed in sqlite3 command")
	}
	tokens, err := tokenizeShellWords(body)
	if err != nil || len(tokens) < 4 || tokens[0] != "sqlite3" {
		return nil, errors.New("permission denied: invalid sqlite3 command syntax")
	}

	sawJSON := false
	positional := make([]string, 0, 2)
	for _, tok := range tokens[1:] {
		if len(positional) == 0 && strings.HasPrefix(tok, "-") {
			switch tok {
			case "-json":
				sawJSON = true
			case "-readonly":
				// Always enforced by s.SqliteQuery.
			default:
				return nil, fmt.Errorf("permission denied: disallowed sqlite3 flag %q", tok)
			}
			continue
		}
		positional = append(positional, tok)
	}
	if !sawJSON || len(positional) != 2 {
		return nil, errors.New("permission denied: sqlite3 must specify -json <dbPath> <query>")
	}

	dbPath, sqlQuery := positional[0], positional[1]
	resolvedDB, err := s.ResolveAllowedPath(dbPath)
	if err != nil {
		return nil, fmt.Errorf("permission denied: sqlite3 path not allowed: %w", err)
	}
	ext := strings.ToLower(filepath.Ext(resolvedDB))
	if ext != ".db" && ext != ".sqlite" && ext != ".sqlite3" {
		return nil, fmt.Errorf("permission denied: database path %q must have .db or .sqlite extension", dbPath)
	}
	if err := validateReadOnlySQL(sqlQuery); err != nil {
		return nil, fmt.Errorf("permission denied: %w", err)
	}

	return &parsedAllowlistedCmd{
		kind:         cmdKindSqlite,
		sqliteDBPath: resolvedDB,
		sqliteQuery:  sqlQuery,
	}, nil
}

var deniedFindFlags = map[string]bool{
	"-exec":    true,
	"-execdir": true,
	"-ok":      true,
	"-okdir":   true,
	"-delete":  true,
	"-fprint":  true,
	"-fprint0": true,
	"-fprintf": true,
	"-fls":     true,
	"-ls":      true,
	"-L":       true,
}

var allowedFindUnaryFlags = map[string]bool{
	"-print":  true,
	"-print0": true,
	"-depth":  true,
	"-not":    true,
	"!":       true,
	"-and":    true,
	"-a":      true,
	"-or":     true,
	"-o":      true,
}

var allowedFindArgFlags = map[string]bool{
	"-maxdepth":  true,
	"-mindepth":  true,
	"-type":      true,
	"-name":      true,
	"-iname":     true,
	"-path":      true,
	"-ipath":     true,
	"-wholename": true,
	"-mtime":     true,
	"-mmin":      true,
	"-ctime":     true,
	"-cmin":      true,
	"-size":      true,
}

func (s *Service) parseFindCommand(cmd string) (*parsedAllowlistedCmd, error) {
	if containsUnquotedAny(cmd, ";", "&&", "||") {
		return nil, errors.New("permission denied: find command cannot chain arbitrary shell commands")
	}
	segments := splitUnquotedPipe(cmd)
	if len(segments) == 0 {
		return nil, errors.New("permission denied: invalid find command")
	}

	findSegment, hadDevNull := stripTrailingDevNull(segments[0])
	if containsUnquotedAny(findSegment, ">", "<") {
		return nil, errors.New("permission denied: redirection is not allowed in find command")
	}

	tokens, err := tokenizeShellWords(findSegment)
	if err != nil || len(tokens) < 2 || tokens[0] != "find" {
		return nil, errors.New("permission denied: invalid find command arguments")
	}

	// Parse leading search root paths (everything before first option/predicate).
	idx := 1
	safeArgs := make([]string, 0, len(tokens))
	rootCount := 0
	for idx < len(tokens) {
		tok := tokens[idx]
		if strings.HasPrefix(tok, "-") || tok == "!" || tok == "(" || tok == ")" {
			break
		}
		resolvedRoot, rerr := s.ResolveAllowedPath(tok)
		if rerr != nil {
			return nil, fmt.Errorf("permission denied: find root %q not allowed: %w", tok, rerr)
		}
		safeArgs = append(safeArgs, resolvedRoot)
		rootCount++
		idx++
	}
	if rootCount == 0 {
		return nil, errors.New("permission denied: find command must specify at least one allowed root path")
	}

	// Validate all find predicates strictly AFTER quote-stripping.
	for idx < len(tokens) {
		flag := tokens[idx]
		if deniedFindFlags[flag] {
			return nil, fmt.Errorf("permission denied: find flag %q is forbidden", flag)
		}
		if allowedFindUnaryFlags[flag] {
			safeArgs = append(safeArgs, flag)
			idx++
			continue
		}
		if allowedFindArgFlags[flag] {
			if idx+1 >= len(tokens) {
				return nil, fmt.Errorf("permission denied: find flag %q missing argument", flag)
			}
			val := tokens[idx+1]
			switch flag {
			case "-maxdepth", "-mindepth":
				n, nerr := strconv.Atoi(val)
				if nerr != nil || n < 0 || n > 20 {
					return nil, fmt.Errorf("permission denied: invalid %s value %q", flag, val)
				}
			case "-type":
				if val != "f" && val != "d" && val != "l" {
					return nil, fmt.Errorf("permission denied: disallowed find -type %q", val)
				}
			}
			safeArgs = append(safeArgs, flag, val)
			idx += 2
			continue
		}
		return nil, fmt.Errorf("permission denied: disallowed find argument %q", flag)
	}

	// Parse trailing read-only pipe stages (executed purely in Go memory).
	pipeStages := make([]pipeStage, 0, len(segments)-1)
	for _, rawStage := range segments[1:] {
		if containsUnquotedAny(rawStage, ">", "<") {
			return nil, errors.New("permission denied: redirection is not allowed in pipe stage")
		}
		stage, serr := parsePipeStage(rawStage)
		if serr != nil {
			return nil, fmt.Errorf("permission denied: %w", serr)
		}
		pipeStages = append(pipeStages, stage)
	}

	return &parsedAllowlistedCmd{
		kind:       cmdKindFind,
		findArgs:   safeArgs,
		hadDevNull: hadDevNull,
		pipeStages: pipeStages,
	}, nil
}

func parsePipeStage(raw string) (pipeStage, error) {
	tokens, err := tokenizeShellWords(raw)
	if err != nil || len(tokens) == 0 {
		return pipeStage{}, errors.New("invalid pipe stage")
	}
	switch tokens[0] {
	case "sort":
		st := pipeStage{kind: pipeSort}
		for _, tok := range tokens[1:] {
			if !strings.HasPrefix(tok, "-") || len(tok) < 2 {
				return pipeStage{}, fmt.Errorf("disallowed sort argument %q", tok)
			}
			for _, ch := range tok[1:] {
				switch ch {
				case 'r':
					st.reverse = true
				case 'u':
					st.unique = true
				case 'f':
					st.foldCase = true
				case 'n':
					st.numeric = true
				default:
					return pipeStage{}, fmt.Errorf("disallowed sort flag -%c", ch)
				}
			}
		}
		return st, nil

	case "head", "tail":
		kind := pipeHead
		if tokens[0] == "tail" {
			kind = pipeTail
		}
		count := 10
		switch len(tokens) {
		case 1:
		case 2:
			arg := tokens[1]
			if !strings.HasPrefix(arg, "-") {
				return pipeStage{}, fmt.Errorf("disallowed %s argument %q", tokens[0], arg)
			}
			n, err := strconv.Atoi(arg[1:])
			if err != nil || n < 0 {
				return pipeStage{}, fmt.Errorf("invalid %s count %q", tokens[0], arg)
			}
			count = n
		case 3:
			if tokens[1] != "-n" {
				return pipeStage{}, fmt.Errorf("disallowed %s flag %q", tokens[0], tokens[1])
			}
			n, err := strconv.Atoi(tokens[2])
			if err != nil || n < 0 {
				return pipeStage{}, fmt.Errorf("invalid %s count %q", tokens[0], tokens[2])
			}
			count = n
		default:
			return pipeStage{}, fmt.Errorf("disallowed %s arguments", tokens[0])
		}
		return pipeStage{kind: kind, count: count}, nil

	case "wc":
		st := pipeStage{kind: pipeWc}
		if len(tokens) == 1 {
			st.wcLines, st.wcWords, st.wcBytes = true, true, true
			return st, nil
		}
		for _, tok := range tokens[1:] {
			if !strings.HasPrefix(tok, "-") || len(tok) < 2 {
				return pipeStage{}, fmt.Errorf("disallowed wc argument %q", tok)
			}
			for _, ch := range tok[1:] {
				switch ch {
				case 'l':
					st.wcLines = true
				case 'w':
					st.wcWords = true
				case 'c':
					st.wcBytes = true
				default:
					return pipeStage{}, fmt.Errorf("disallowed wc flag -%c", ch)
				}
			}
		}
		return st, nil

	default:
		return pipeStage{}, fmt.Errorf("disallowed pipe stage %q", tokens[0])
	}
}

func applyPipeStages(input string, stages []pipeStage) string {
	out := input
	for _, st := range stages {
		switch st.kind {
		case pipeSort:
			lines := splitLinesPreserveNone(out)
			sort.SliceStable(lines, func(i, j int) bool {
				a, b := lines[i], lines[j]
				var less bool
				if st.numeric {
					fa, ea := strconv.ParseFloat(strings.TrimSpace(a), 64)
					fb, eb := strconv.ParseFloat(strings.TrimSpace(b), 64)
					if ea == nil && eb == nil && fa != fb {
						less = fa < fb
					} else if st.foldCase {
						less = strings.ToLower(a) < strings.ToLower(b)
					} else {
						less = a < b
					}
				} else if st.foldCase {
					la, lb := strings.ToLower(a), strings.ToLower(b)
					if la != lb {
						less = la < lb
					} else {
						less = a < b
					}
				} else {
					less = a < b
				}
				if st.reverse {
					return !less && a != b
				}
				return less
			})
			if st.unique && len(lines) > 1 {
				dedup := lines[:1]
				for _, l := range lines[1:] {
					prev := dedup[len(dedup)-1]
					same := l == prev
					if st.foldCase {
						same = strings.EqualFold(l, prev)
					}
					if !same {
						dedup = append(dedup, l)
					}
				}
				lines = dedup
			}
			out = joinLines(lines)

		case pipeHead:
			lines := splitLinesPreserveNone(out)
			if st.count < len(lines) {
				lines = lines[:st.count]
			}
			out = joinLines(lines)

		case pipeTail:
			lines := splitLinesPreserveNone(out)
			if st.count < len(lines) {
				lines = lines[len(lines)-st.count:]
			}
			out = joinLines(lines)

		case pipeWc:
			var parts []string
			if st.wcLines {
				parts = append(parts, strconv.Itoa(strings.Count(out, "\n")))
			}
			if st.wcWords {
				parts = append(parts, strconv.Itoa(len(strings.Fields(out))))
			}
			if st.wcBytes {
				parts = append(parts, strconv.Itoa(len(out)))
			}
			out = strings.Join(parts, " ") + "\n"
		}
	}
	return out
}

func splitLinesPreserveNone(s string) []string {
	if s == "" {
		return nil
	}
	trimmed := strings.TrimSuffix(s, "\n")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func joinLines(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	return strings.Join(lines, "\n") + "\n"
}

func stripTrailingDevNull(s string) (string, bool) {
	t := strings.TrimSpace(s)
	const suffix = "2>/dev/null"
	if strings.HasSuffix(t, suffix) {
		prefix := t[:len(t)-len(suffix)]
		if len(prefix) > 0 && (prefix[len(prefix)-1] == ' ' || prefix[len(prefix)-1] == '\t') {
			return strings.TrimSpace(prefix), true
		}
	}
	return t, false
}

func indexUnquoted(s, sep string) int {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '\\' && !inSingle && i+1 < len(s) {
			i++
			continue
		}
		if !inSingle && !inDouble && strings.HasPrefix(s[i:], sep) {
			return i
		}
	}
	return -1
}

// tokenizeShellWords performs strict POSIX-style word splitting without variable expansion,
// subshells, or shell operators. Any unquoted operator or double-quoted $/backtick is rejected.
func tokenizeShellWords(s string) ([]string, error) {
	var words []string
	var cur strings.Builder
	inWord := false
	inSingle := false
	inDouble := false

	for i := 0; i < len(s); i++ {
		c := s[i]
		if inSingle {
			if c == '\'' {
				inSingle = false
				continue
			}
			cur.WriteByte(c)
			continue
		}
		if inDouble {
			if c == '"' {
				inDouble = false
				continue
			}
			if c == '$' || c == '`' {
				return nil, errors.New("shell expansion inside double quotes is not allowed")
			}
			if c == '\\' {
				if i+1 >= len(s) {
					return nil, errors.New("unterminated escape in double quotes")
				}
				next := s[i+1]
				if next == '"' || next == '\\' || next == '$' || next == '`' {
					cur.WriteByte(next)
				} else {
					cur.WriteByte('\\')
					cur.WriteByte(next)
				}
				i++
				continue
			}
			cur.WriteByte(c)
			continue
		}

		// Outside quotes
		switch c {
		case ' ', '\t':
			if inWord {
				words = append(words, cur.String())
				cur.Reset()
				inWord = false
			}
		case '\'':
			inSingle = true
			inWord = true
		case '"':
			inDouble = true
			inWord = true
		case '\\':
			if i+1 >= len(s) {
				return nil, errors.New("trailing backslash")
			}
			i++
			cur.WriteByte(s[i])
			inWord = true
		case ';', '|', '&', '>', '<', '(', ')', '`', '$', '\n', '\r':
			return nil, fmt.Errorf("disallowed unquoted shell metacharacter %q", c)
		default:
			cur.WriteByte(c)
			inWord = true
		}
	}

	if inSingle || inDouble {
		return nil, errors.New("unterminated quote")
	}
	if inWord {
		words = append(words, cur.String())
	}
	return words, nil
}

func validateDollarSubshells(cmd string) error {
	allowedSubshells := map[string]bool{
		`$(stat -f %m "$dir/$rel" 2>/dev/null || stat -c %Y "$dir/$rel" 2>/dev/null || echo 0)`: true,
		`$(basename "$d")`: true,
	}
	for i := 0; i < len(cmd)-1; i++ {
		if cmd[i] == '$' && cmd[i+1] == '(' {
			// Allow simple arithmetic expansion $((...))
			if i+2 < len(cmd) && cmd[i+2] == '(' {
				end := strings.Index(cmd[i+3:], "))")
				if end < 0 {
					return errors.New("unterminated arithmetic expansion")
				}
				expr := cmd[i+3 : i+3+end]
				for _, r := range expr {
					if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '+' || r == '-' || r == ' ' || r == '_') {
						return errors.New("disallowed expression in arithmetic expansion")
					}
				}
				i += 3 + end + 1
				continue
			}
			// Find matching closing paren
			depth := 0
			end := -1
			for j := i + 1; j < len(cmd); j++ {
				if cmd[j] == '(' {
					depth++
				} else if cmd[j] == ')' {
					depth--
					if depth == 0 {
						end = j
						break
					}
				}
			}
			if end < 0 {
				return errors.New("unterminated command substitution")
			}
			sub := cmd[i : end+1]
			if !allowedSubshells[sub] {
				return fmt.Errorf("command substitution %q is not allowed", sub)
			}
			i = end
		}
	}
	return nil
}

// --- SQL Read-Only Lexical Validator ---

type sqlTokKind int

const (
	sqlWord sqlTokKind = iota
	sqlLiteral
	sqlSemi
	sqlEq
	sqlLParen
	sqlRParen
	sqlDot
	sqlOther
)

type sqlToken struct {
	kind sqlTokKind
	text string
}

var readOnlyArglessPragmas = map[string]bool{
	"database_list":   true,
	"table_list":      true,
	"collation_list":  true,
	"function_list":   true,
	"module_list":     true,
	"pragma_list":     true,
	"compile_options": true,
	"encoding":        true,
	"page_size":       true,
	"page_count":      true,
	"schema_version":  true,
	"user_version":    true,
	"application_id":  true,
	"data_version":    true,
	"freelist_count":  true,
	"journal_mode":    true,
	"foreign_keys":    true,
	"cache_size":      true,
	"integrity_check": true,
	"quick_check":     true,
}

var readOnlyIntrospectionPragmas = map[string]bool{
	"table_info":       true,
	"table_xinfo":      true,
	"table_list":       true,
	"index_list":       true,
	"index_info":       true,
	"index_xinfo":      true,
	"foreign_key_list": true,
}

var mutatingSQLKeywords = map[string]bool{
	"INSERT":    true,
	"UPDATE":    true,
	"DELETE":    true,
	"DROP":      true,
	"ALTER":     true,
	"CREATE":    true,
	"ATTACH":    true,
	"DETACH":    true,
	"VACUUM":    true,
	"REINDEX":   true,
	"BEGIN":     true,
	"COMMIT":    true,
	"ROLLBACK":  true,
	"SAVEPOINT": true,
	"RELEASE":   true,
	"PRAGMA":    true,
}

func validateReadOnlySQL(query string) error {
	if strings.ContainsRune(query, 0) {
		return errors.New("sql query contains null byte")
	}
	for _, line := range strings.Split(query, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, ".") {
			return errors.New("sqlite dot-commands are not allowed")
		}
	}

	tokens, err := tokenizeSQL(query)
	if err != nil {
		return err
	}
	if len(tokens) == 0 {
		return errors.New("sql query is empty")
	}

	// Reject any semicolon outside string literals except a single optional trailing semicolon.
	for i, tok := range tokens {
		if tok.kind == sqlSemi {
			if i != len(tokens)-1 {
				return errors.New("multi-statement SQL queries are not allowed")
			}
		}
	}
	if tokens[len(tokens)-1].kind == sqlSemi {
		tokens = tokens[:len(tokens)-1]
	}
	if len(tokens) == 0 {
		return errors.New("sql query is empty")
	}

	if tokens[0].kind != sqlWord {
		return errors.New("only read-only SQL queries (SELECT, WITH, EXPLAIN, PRAGMA) are allowed")
	}
	first := strings.ToUpper(tokens[0].text)
	switch first {
	case "PRAGMA":
		return validateReadOnlyPragma(tokens[1:])
	case "SELECT", "WITH", "EXPLAIN":
		for i, tok := range tokens {
			if tok.kind != sqlWord {
				continue
			}
			upper := strings.ToUpper(tok.text)
			if mutatingSQLKeywords[upper] {
				return fmt.Errorf("mutating or disallowed SQL keyword %q is not allowed", upper)
			}
			if upper == "REPLACE" {
				// Allow REPLACE(...) string function inside SELECT expressions, reject REPLACE INTO statements.
				if i+1 >= len(tokens) || tokens[i+1].kind != sqlLParen {
					return errors.New("mutating SQL keyword \"REPLACE\" is not allowed")
				}
			}
		}
		return nil
	default:
		return errors.New("only read-only SQL queries (SELECT, WITH, EXPLAIN, PRAGMA) are allowed")
	}
}

func validateReadOnlyPragma(rest []sqlToken) error {
	if len(rest) == 0 {
		return errors.New("incomplete PRAGMA statement")
	}
	for _, tok := range rest {
		if tok.kind == sqlEq {
			return errors.New("write-side-effect PRAGMA assignment is not allowed")
		}
	}

	// Support optional schema prefix: PRAGMA main.table_info(...)
	idx := 0
	if rest[idx].kind != sqlWord && rest[idx].kind != sqlLiteral {
		return errors.New("invalid PRAGMA name")
	}
	name := strings.ToLower(unquoteSQLIdent(rest[idx].text))
	idx++
	if idx+1 < len(rest) && rest[idx].kind == sqlDot {
		if rest[idx+1].kind != sqlWord && rest[idx+1].kind != sqlLiteral {
			return errors.New("invalid schema-qualified PRAGMA name")
		}
		name = strings.ToLower(unquoteSQLIdent(rest[idx+1].text))
		idx += 2
	}

	rem := rest[idx:]
	if len(rem) == 0 {
		if readOnlyArglessPragmas[name] {
			return nil
		}
		return fmt.Errorf("PRAGMA %q is not in read-only allowlist", name)
	}

	// Parenthesized argument form: ONLY allowed for read-only introspection pragmas.
	if readOnlyIntrospectionPragmas[name] &&
		len(rem) == 3 &&
		rem[0].kind == sqlLParen &&
		(rem[1].kind == sqlWord || rem[1].kind == sqlLiteral) &&
		rem[2].kind == sqlRParen {
		return nil
	}
	return fmt.Errorf("write-side-effect or disallowed PRAGMA %q is not allowed", name)
}

func unquoteSQLIdent(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') ||
			(s[0] == '`' && s[len(s)-1] == '`') ||
			(s[0] == '[' && s[len(s)-1] == ']') ||
			(s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func tokenizeSQL(q string) ([]sqlToken, error) {
	var tokens []sqlToken
	n := len(q)
	for i := 0; i < n; {
		c := q[i]
		// Whitespace
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		// Line comment --
		if c == '-' && i+1 < n && q[i+1] == '-' {
			i += 2
			for i < n && q[i] != '\n' {
				i++
			}
			continue
		}
		// Block comment /* ... */
		if c == '/' && i+1 < n && q[i+1] == '*' {
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				return nil, errors.New("unterminated SQL block comment")
			}
			i += 2 + end + 2
			continue
		}
		// Single-quoted string literal, double-quoted or backtick identifier
		if c == '\'' || c == '"' || c == '`' {
			quote := c
			start := i
			i++
			closed := false
			for i < n {
				if q[i] == quote {
					if i+1 < n && q[i+1] == quote {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return nil, errors.New("unterminated SQL quoted literal")
			}
			tokens = append(tokens, sqlToken{kind: sqlLiteral, text: q[start:i]})
			continue
		}
		// Bracket-quoted identifier [...]
		if c == '[' {
			start := i
			end := strings.IndexByte(q[i+1:], ']')
			if end < 0 {
				return nil, errors.New("unterminated SQL bracket identifier")
			}
			i += 1 + end + 1
			tokens = append(tokens, sqlToken{kind: sqlLiteral, text: q[start:i]})
			continue
		}
		// Word / identifier
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
			start := i
			i++
			for i < n && ((q[i] >= 'a' && q[i] <= 'z') || (q[i] >= 'A' && q[i] <= 'Z') || (q[i] >= '0' && q[i] <= '9') || q[i] == '_') {
				i++
			}
			tokens = append(tokens, sqlToken{kind: sqlWord, text: q[start:i]})
			continue
		}
		switch c {
		case ';':
			tokens = append(tokens, sqlToken{kind: sqlSemi, text: ";"})
		case '=':
			tokens = append(tokens, sqlToken{kind: sqlEq, text: "="})
		case '(':
			tokens = append(tokens, sqlToken{kind: sqlLParen, text: "("})
		case ')':
			tokens = append(tokens, sqlToken{kind: sqlRParen, text: ")"})
		case '.':
			tokens = append(tokens, sqlToken{kind: sqlDot, text: "."})
		default:
			tokens = append(tokens, sqlToken{kind: sqlOther, text: q[i : i+1]})
		}
		i++
	}
	return tokens, nil
}

func containsUnquotedAny(s string, needles ...string) bool {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '\\' && !inSingle && i+1 < len(s) {
			i++
			continue
		}
		if !inSingle && !inDouble {
			for _, n := range needles {
				if strings.HasPrefix(s[i:], n) {
					return true
				}
			}
		}
	}
	return false
}

func splitUnquotedPipe(s string) []string {
	var out []string
	inSingle := false
	inDouble := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '\\' && !inSingle && i+1 < len(s) {
			i++
			continue
		}
		if !inSingle && !inDouble && c == '|' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}

func splitUnquotedDoubleAmp(s string) []string {
	var out []string
	inSingle := false
	inDouble := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '\\' && !inSingle && i+1 < len(s) {
			i++
			continue
		}
		if !inSingle && !inDouble && i+1 < len(s) && s[i] == '&' && s[i+1] == '&' {
			out = append(out, s[start:i])
			start = i + 2
			i++
		}
	}
	out = append(out, s[start:])
	return out
}

// --- Path, UTF-8, MIME, Process & Detection Helpers ---

func evalSymlinksPrefix(p string) string {
	clean := filepath.Clean(p)
	cur := clean
	var tail []string
	for {
		if rp, err := filepath.EvalSymlinks(cur); err == nil {
			if len(tail) == 0 {
				return filepath.Clean(rp)
			}
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, rp)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return clean
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func isWithinAnyRoot(p string, roots []string) bool {
	for _, r := range roots {
		if isWithinRoot(p, r) {
			return true
		}
	}
	return false
}

func isWithinRoot(p, root string) bool {
	p = filepath.Clean(p)
	root = filepath.Clean(root)
	if root == string(filepath.Separator) {
		return strings.HasPrefix(p, root)
	}
	if p == root {
		return true
	}
	return strings.HasPrefix(p, root+string(filepath.Separator))
}

func trimIncompleteTrailingUTF8(b []byte) []byte {
	n := len(b)
	if n == 0 || b[n-1] < 0x80 {
		return b
	}
	start := n - 1
	for start > 0 && (n-1-start) < 3 && (b[start]&0xC0) == 0x80 {
		start--
	}
	if !utf8.FullRune(b[start:]) {
		return b[:start]
	}
	return b
}

func detectMimeType(p string) string {
	ext := strings.ToLower(filepath.Ext(p))
	if m, ok := mimeByExt[ext]; ok {
		return m
	}
	return "text/plain"
}

func detectBinaryMimeType(p string, data []byte) string {
	ext := strings.ToLower(filepath.Ext(p))
	if m, ok := mimeByExt[ext]; ok {
		return m
	}
	if ext != "" {
		if m := mime.TypeByExtension(ext); m != "" {
			if semi := strings.IndexByte(m, ';'); semi >= 0 {
				m = strings.TrimSpace(m[:semi])
			}
			return m
		}
	}
	if len(data) > 0 {
		m := http.DetectContentType(data)
		if semi := strings.IndexByte(m, ';'); semi >= 0 {
			m = strings.TrimSpace(m[:semi])
		}
		return m
	}
	return "application/octet-stream"
}

func isBinaryMime(mimeType string) bool {
	return (strings.HasPrefix(mimeType, "image/") && mimeType != "image/svg+xml") ||
		mimeType == "application/pdf" ||
		mimeType == "application/octet-stream"
}

func detectTechStack(dir string) string {
	switch {
	case fileExists(filepath.Join(dir, "AppScope", "app.json5")):
		return "harmony"
	case fileExists(filepath.Join(dir, "go.mod")):
		return "go"
	case fileExists(filepath.Join(dir, "Cargo.toml")):
		return "rust"
	case fileExists(filepath.Join(dir, "pyproject.toml")) || fileExists(filepath.Join(dir, "requirements.txt")):
		return "python"
	case fileExists(filepath.Join(dir, "build.gradle")) || fileExists(filepath.Join(dir, "build.gradle.kts")):
		return "android"
	case fileExists(filepath.Join(dir, "Package.swift")):
		return "swift"
	case fileExists(filepath.Join(dir, "package.json")):
		return "node"
	default:
		return ""
	}
}

func isTextOnlySVG(svgPath string) bool {
	f, err := os.Open(svgPath)
	if err != nil {
		return false
	}
	defer f.Close()
	buf := make([]byte, 8192)
	n, _ := f.Read(buf)
	low := strings.ToLower(string(buf[:n]))
	return strings.Contains(low, "<text") &&
		!strings.Contains(low, "<path") &&
		!strings.Contains(low, "<circle") &&
		!strings.Contains(low, "<polygon") &&
		!strings.Contains(low, "<ellipse")
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func (s *Service) formatParentLabel(parent string) string {
	parent = filepath.Clean(parent)
	if parent == s.homeDir {
		return "~"
	}
	if strings.HasPrefix(parent, s.homeDir+string(filepath.Separator)) {
		return "~" + filepath.ToSlash(parent[len(s.homeDir):])
	}
	return parent
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

func isGitWorkTree(ctx context.Context, cwd string) bool {
	out, err := runCommandCapped(ctx, cwd, 1024, "git", "rev-parse", "--is-inside-work-tree")
	return err == nil && strings.TrimSpace(string(out)) == "true"
}

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	remaining := l.max - l.buf.Len()
	if remaining > 0 {
		if len(p) > remaining {
			l.buf.Write(p[:remaining])
		} else {
			l.buf.Write(p)
		}
	}
	return len(p), nil
}

func runCommandCapped(ctx context.Context, dir string, maxBytes int, name string, args ...string) ([]byte, error) {
	return runCommandCappedOpts(ctx, dir, maxBytes, false, name, args...)
}

func runCommandCappedOpts(ctx context.Context, dir string, maxBytes int, allowExit1WithOutput bool, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 500 * time.Millisecond

	stdout := &limitedBuffer{max: maxBytes}
	stderr := &limitedBuffer{max: 64 * 1024}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if allowExit1WithOutput {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 && stdout.buf.Len() > 0 {
				return stdout.buf.Bytes(), nil
			}
		}
		errMsg := strings.TrimSpace(stderr.buf.String())
		if errMsg != "" {
			return nil, fmt.Errorf("%s failed: %w: %s", name, err, errMsg)
		}
		return nil, fmt.Errorf("%s failed: %w", name, err)
	}
	return stdout.buf.Bytes(), nil
}
