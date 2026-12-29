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
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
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
	reBranchAB          = regexp.MustCompile(`\+(\d+)\s+-(\d+)`)
	reDangerousCmd      = regexp.MustCompile(`(?i)(^|[;&|(\s])(/usr/local/bin/|/usr/sbin/|/usr/bin/|/sbin/|/bin/)?(rm|sudo|su|dd|mkfs(\.[a-z0-9_]+)?|shutdown|reboot|halt|poweroff|curl|wget|kill|killall|pkill|chmod|chown|chgrp|mv|eval|exec|nc|ncat|ssh|scp|rsync|ftp|shred|truncate|unlink|tee|bash|zsh)(\s|$|[;&|)])`)
	reDangerousRedirect = regexp.MustCompile(`(^|[^0-9])>>?\s*/`)
	reAgyModels         = regexp.MustCompile(`^agy\s+models(\s+2>/dev/null)?$`)
	reSafePipeTarget    = regexp.MustCompile(`^(sort(\s+-[a-zA-Z0-9]+)*|head(\s+(-n\s+)?-?\d+)?|tail(\s+(-n\s+)?-?\d+)?|wc(\s+-[lwc]+)?)$`)
	reFindDangerFlag    = regexp.MustCompile(`(^|\s)-(exec|execdir|delete|ok|okdir|fprint|fprintf|fls)(\s|$)`)
	reSQLReadOnlyStart  = regexp.MustCompile(`(?i)^(select|with|explain|pragma)\b`)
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

// NewService constructs a host Service sandboxed to homeDir and /tmp/herdr-uploads.
func NewService(homeDir string) *Service {
	home := strings.TrimSpace(homeDir)
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil && h != "" {
			home = h
		} else {
			home = "/"
		}
	}
	home = filepath.Clean(home)
	if abs, err := filepath.Abs(home); err == nil {
		home = abs
	}

	rawRoots := []string{home, "/tmp/herdr-uploads"}
	allowedRoots := make([]string, 0, len(rawRoots)*2)
	allowedRealRoots := make([]string, 0, len(rawRoots)*2)

	addUnique := func(dst *[]string, p string) {
		p = filepath.Clean(p)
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
// symlink-resolved target stay within homeDir or /tmp/herdr-uploads.
func (s *Service) ResolveAllowedPath(rawPath string) (string, error) {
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

	emitted = trimIncompleteTrailingUTF8(emitted)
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

// ReadBinary reads up to maxBytes of a file and returns it base64-encoded with a detected MIME type.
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

	data, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)))
	if err != nil {
		return nil, err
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

	statusOut, err := runCommandCapped(runCtx, resolvedCwd, 512*1024, "git", "status", "--porcelain=v2", "--branch")
	if err == nil {
		for _, line := range strings.Split(string(statusOut), "\n") {
			line = strings.TrimRight(line, "\r")
			switch {
			case strings.HasPrefix(line, "# branch.head "):
				res.Branch = strings.TrimSpace(line[len("# branch.head "):])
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

	argsHead := []string{"diff", "HEAD", "--no-color", "--unified=3"}
	argsWork := []string{"diff", "--no-color", "--unified=3"}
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

	out, err := runCommandCapped(runCtx, "", maxExecOutputBytes, "sqlite3", "-readonly", "-json", resolved, query)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// ExecReadOnlyAllowlisted executes strictly allowlisted read-only shell commands used by Molly Herdr.
func (s *Service) ExecReadOnlyAllowlisted(ctx context.Context, command string, timeoutMs int) (string, error) {
	trimmed := strings.TrimSpace(command)
	if err := s.validateAllowlistedCommand(trimmed); err != nil {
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

	cmd := exec.CommandContext(runCtx, "/bin/sh", "-c", trimmed)
	cmd.Dir = s.homeDir
	stdout := &limitedBuffer{max: maxExecOutputBytes}
	stderr := &limitedBuffer{max: 64 * 1024}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		if runCtx.Err() != nil {
			return "", runCtx.Err()
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && stdout.buf.Len() > 0 {
			code := exitErr.ExitCode()
			if code == 1 || code == 141 {
				return stdout.buf.String(), nil
			}
		}
		errMsg := strings.TrimSpace(stderr.buf.String())
		if errMsg != "" {
			return "", fmt.Errorf("command failed: %w: %s", err, errMsg)
		}
		return "", fmt.Errorf("command failed: %w", err)
	}
	return stdout.buf.String(), nil
}

// --- Security & Command Validation Helpers ---

func (s *Service) validateAllowlistedCommand(cmd string) error {
	if cmd == "" {
		return errors.New("command is empty")
	}
	if len(cmd) > 32*1024 {
		return errors.New("command exceeds maximum length")
	}
	if strings.ContainsRune(cmd, 0) || strings.ContainsAny(cmd, "\r\n") {
		return errors.New("command contains disallowed control characters")
	}
	if strings.ContainsRune(cmd, '`') {
		return errors.New("backtick command substitution is not allowed")
	}

	// Reject explicit destructive commands / tokens.
	if reDangerousCmd.MatchString(cmd) {
		return errors.New("command matches denied destructive or privileged pattern")
	}

	// Strip benign /dev/null redirections before checking for output redirections to filesystem paths.
	withoutDevNull := strings.ReplaceAll(cmd, "2>/dev/null", "")
	withoutDevNull = strings.ReplaceAll(withoutDevNull, ">/dev/null", "")
	if reDangerousRedirect.MatchString(withoutDevNull) {
		return errors.New("output redirection to filesystem path is not allowed")
	}

	// Validate any $(...) substitutions: only arithmetic $((...)) and the two exact Herdr probe helpers are allowed.
	if err := validateDollarSubshells(cmd); err != nil {
		return err
	}

	// Match strict allowlisted patterns used by Molly Herdr.
	switch {
	case reAgyModels.MatchString(cmd):
		return nil

	case strings.HasPrefix(cmd, "find "):
		return validateFindCommand(cmd)

	case strings.HasPrefix(cmd, "sqlite3 -json ") || strings.HasPrefix(cmd, "sqlite3 -readonly -json "):
		return validateSqliteShellCommand(cmd)

	case strings.HasPrefix(cmd, `if [ -n "$XDG_DATA_HOME" ]`):
		return validateXdgProbeCommand(cmd)

	case strings.HasPrefix(cmd, "mkdir -p -- "):
		return s.validateMkdirCommand(cmd)

	case strings.HasPrefix(cmd, "for dir in "):
		return validateIconProbeCommand(cmd)

	case strings.HasPrefix(cmd, "c=0; for root in ") || strings.HasPrefix(cmd, "for root in "):
		return validateIndexProbeCommand(cmd)

	default:
		return errors.New("command is not in read-only allowlist")
	}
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

func validateFindCommand(cmd string) error {
	if reFindDangerFlag.MatchString(cmd) {
		return errors.New("find command contains disallowed action flag")
	}
	if containsUnquotedAny(cmd, ";", "&&", "||") {
		return errors.New("find command cannot chain arbitrary shell commands")
	}
	segments := splitUnquotedPipe(cmd)
	if len(segments) == 0 {
		return errors.New("invalid find command")
	}
	// Trailing pipeline stages may only be read-only filters (sort, head, tail, wc).
	for _, seg := range segments[1:] {
		s := strings.TrimSpace(seg)
		if !reSafePipeTarget.MatchString(s) {
			return fmt.Errorf("disallowed pipe stage %q in find command", s)
		}
	}
	return nil
}

func validateSqliteShellCommand(cmd string) error {
	if containsUnquotedAny(cmd, ";", "&&", "||", "|") {
		return errors.New("sqlite3 command cannot chain shell operators")
	}
	lower := strings.ToLower(cmd)
	for _, dot := range []string{".shell", ".system", ".output", ".once", ".save", ".load", ".import", ".read", ".cd"} {
		if strings.Contains(lower, dot) {
			return errors.New("sqlite3 dot-commands are not allowed")
		}
	}
	return nil
}

func validateXdgProbeCommand(cmd string) error {
	if !strings.HasSuffix(cmd, "; fi") {
		return errors.New("invalid XDG_DATA_HOME probe syntax")
	}
	if strings.Contains(cmd, "|") {
		return errors.New("pipes are not allowed in XDG_DATA_HOME probe")
	}
	return nil
}

func (s *Service) validateMkdirCommand(cmd string) error {
	if containsUnquotedAny(cmd, ";", "|", "||") {
		return errors.New("mkdir command contains disallowed shell operators")
	}
	rest := strings.TrimSpace(cmd[len("mkdir -p -- "):])
	// Optionally followed by: && printf '%s' <quotedPath>
	parts := splitUnquotedDoubleAmp(rest)
	if len(parts) > 2 {
		return errors.New("mkdir command has too many chained stages")
	}
	targetRaw := strings.TrimSpace(parts[0])
	targetPath, ok := unquoteSingleOrPlain(targetRaw)
	if !ok || targetPath == "" {
		return errors.New("mkdir target must be a single path")
	}
	if _, err := s.ResolveAllowedPath(targetPath); err != nil {
		return fmt.Errorf("mkdir target not allowed: %w", err)
	}
	if len(parts) == 2 {
		second := strings.TrimSpace(parts[1])
		if !strings.HasPrefix(second, "printf '%s' ") {
			return errors.New("only printf '%s' <path> may follow mkdir -p --")
		}
		echoArg := strings.TrimSpace(second[len("printf '%s' "):])
		if _, ok := unquoteSingleOrPlain(echoArg); !ok {
			return errors.New("invalid printf argument after mkdir")
		}
	}
	return nil
}

func validateIconProbeCommand(cmd string) error {
	if !strings.HasSuffix(cmd, "; done") {
		return errors.New("icon probe loop must end with '; done'")
	}
	if !strings.Contains(cmd, `printf '%s\t%s\t%s\t%s\n'`) {
		return errors.New("invalid icon probe format")
	}
	return nil
}

func validateIndexProbeCommand(cmd string) error {
	if !strings.HasSuffix(cmd, "; done") {
		return errors.New("index probe loop must end with '; done'")
	}
	if !strings.Contains(cmd, `printf '1\t%s\n'`) && !strings.Contains(cmd, `printf '0\t%s\n'`) {
		return errors.New("invalid index probe format")
	}
	return nil
}

func validateReadOnlySQL(query string) error {
	for _, line := range strings.Split(query, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, ".") {
			return errors.New("sqlite dot-commands are not allowed")
		}
	}
	cleaned := stripLeadingSQLComments(query)
	if !reSQLReadOnlyStart.MatchString(cleaned) {
		return errors.New("only read-only SQL queries (SELECT, WITH, EXPLAIN, PRAGMA) are allowed")
	}
	return nil
}

func stripLeadingSQLComments(q string) string {
	s := strings.TrimSpace(q)
	for {
		if strings.HasPrefix(s, "--") {
			idx := strings.IndexByte(s, '\n')
			if idx < 0 {
				return ""
			}
			s = strings.TrimSpace(s[idx+1:])
			continue
		}
		if strings.HasPrefix(s, "/*") {
			idx := strings.Index(s[2:], "*/")
			if idx < 0 {
				return ""
			}
			s = strings.TrimSpace(s[idx+4:])
			continue
		}
		break
	}
	return s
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

func unquoteSingleOrPlain(arg string) (string, bool) {
	if arg == "" {
		return "", false
	}
	if strings.HasPrefix(arg, "'") && strings.HasSuffix(arg, "'") && len(arg) >= 2 {
		// Standard POSIX single-quote unescape ('\'')
		inner := arg[1 : len(arg)-1]
		var b strings.Builder
		for i := 0; i < len(inner); i++ {
			if inner[i] == '\'' {
				if strings.HasPrefix(inner[i:], `'\''`) {
					b.WriteByte('\'')
					i += 3
					continue
				}
				return "", false
			}
			b.WriteByte(inner[i])
		}
		return b.String(), true
	}
	if strings.ContainsAny(arg, " \t'\"$&;|<>()*?[]") {
		return "", false
	}
	return arg, true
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
	cmd := exec.CommandContext(ctx, name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	stdout := &limitedBuffer{max: maxBytes}
	stderr := &limitedBuffer{max: 64 * 1024}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		errMsg := strings.TrimSpace(stderr.buf.String())
		if errMsg != "" {
			return nil, fmt.Errorf("%s failed: %w: %s", name, err, errMsg)
		}
		return nil, fmt.Errorf("%s failed: %w", name, err)
	}
	return stdout.buf.Bytes(), nil
}
