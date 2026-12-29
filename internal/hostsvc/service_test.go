package hostsvc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestResolveAllowedPath(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)

	if svc.HomeDir() != filepath.Clean(home) {
		t.Fatalf("HomeDir() = %q, want %q", svc.HomeDir(), filepath.Clean(home))
	}

	// Valid paths
	got, err := svc.ResolveAllowedPath("~")
	if err != nil || got != svc.HomeDir() {
		t.Fatalf("ResolveAllowedPath(~) = (%q, %v), want (%q, nil)", got, err, svc.HomeDir())
	}

	got, err = svc.ResolveAllowedPath("~/sub/dir/../file.txt")
	want := filepath.Join(svc.HomeDir(), "sub", "file.txt")
	if err != nil || got != want {
		t.Fatalf("ResolveAllowedPath(~/sub/dir/../file.txt) = (%q, %v), want (%q, nil)", got, err, want)
	}

	got, err = svc.ResolveAllowedPath("/tmp/herdr-uploads/pane1/img.png")
	if err != nil || got != "/tmp/herdr-uploads/pane1/img.png" {
		t.Fatalf("ResolveAllowedPath(/tmp/herdr-uploads/...) = (%q, %v)", got, err)
	}

	// Disallowed paths
	disallowed := []string{
		"",
		"   ",
		"relative/path.txt",
		"~otheruser/secret",
		"~/../etc/passwd",
		filepath.Join(home, "..", "outside.txt"),
		home + "2/collision.txt",
		"/etc/passwd",
		"/tmp/other-dir/file.txt",
		filepath.Join(home, "bad\x00name"),
	}
	for _, p := range disallowed {
		if res, err := svc.ResolveAllowedPath(p); err == nil {
			t.Errorf("ResolveAllowedPath(%q) unexpectedly succeeded with %q", p, res)
		}
	}

	// Symlink escape test
	escapeLink := filepath.Join(home, "escape_etc")
	if err := os.Symlink("/etc", escapeLink); err != nil {
		t.Fatalf("symlink setup failed: %v", err)
	}
	if res, err := svc.ResolveAllowedPath(filepath.Join(escapeLink, "hosts")); err == nil {
		t.Errorf("ResolveAllowedPath via symlink escape unexpectedly succeeded with %q", res)
	}
}

func TestStatListDirMkdir(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)

	created, err := svc.Mkdir("~/workspace/nested/sub")
	if err != nil {
		t.Fatalf("Mkdir failed: %v", err)
	}
	if created != filepath.Join(home, "workspace", "nested", "sub") {
		t.Fatalf("Mkdir returned %q", created)
	}

	// Stat non-existent inside home
	st, err := svc.Stat("~/does-not-exist.txt")
	if err != nil {
		t.Fatalf("Stat missing returned err: %v", err)
	}
	if st.Exists {
		t.Fatalf("expected Exists=false for missing file")
	}

	// Stat disallowed outside home
	if _, err := svc.Stat("/etc/hosts"); err == nil {
		t.Fatalf("Stat(/etc/hosts) should fail")
	}

	// Create files and ignored dirs
	wsDir := filepath.Join(home, "workspace")
	if err := os.MkdirAll(filepath.Join(wsDir, "node_modules"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "alpha.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "Beta.txt"), []byte("world!"), 0o644); err != nil {
		t.Fatal(err)
	}

	stFile, err := svc.Stat("~/workspace/alpha.txt")
	if err != nil || !stFile.Exists || stFile.IsDir || stFile.SizeBytes != 5 || stFile.MtimeMs <= 0 {
		t.Fatalf("unexpected Stat file result: %+v, err=%v", stFile, err)
	}

	entries, err := svc.ListDir("~/workspace")
	if err != nil {
		t.Fatalf("ListDir failed: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("ListDir len = %d, want 4: %+v", len(entries), entries)
	}
	// Directories first (nested, node_modules), then files (alpha.txt, Beta.txt)
	if !entries[0].IsDir || entries[0].Name != "nested" || entries[0].Ignored {
		t.Errorf("entries[0] = %+v", entries[0])
	}
	if !entries[1].IsDir || entries[1].Name != "node_modules" || !entries[1].Ignored {
		t.Errorf("entries[1] = %+v", entries[1])
	}
	if entries[2].IsDir || entries[2].Name != "alpha.txt" {
		t.Errorf("entries[2] = %+v", entries[2])
	}
	if entries[3].IsDir || entries[3].Name != "Beta.txt" {
		t.Errorf("entries[3] = %+v", entries[3])
	}
}

func TestReadChunkNewlineAndUTF8Alignment(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)

	// 1. Multi-line JSONL newline alignment
	lines := "{\"seq\":1,\"msg\":\"first\"}\n{\"seq\":2,\"msg\":\"你好世界\"}\n{\"seq\":3,\"msg\":\"third\"}\n"
	p1 := filepath.Join(home, "transcript.jsonl")
	if err := os.WriteFile(p1, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	c1, err := svc.ReadChunk(p1, 0, 35, true)
	if err != nil {
		t.Fatalf("ReadChunk 1 failed: %v", err)
	}
	if c1.EOF {
		t.Fatalf("expected EOF=false on first chunk")
	}
	if !strings.HasSuffix(c1.UTF8Text, "\n") {
		t.Fatalf("expected newline-aligned chunk, got %q", c1.UTF8Text)
	}
	if c1.NextOffset != int64(len(c1.UTF8Text)) {
		t.Fatalf("NextOffset=%d != len(UTF8Text)=%d", c1.NextOffset, len(c1.UTF8Text))
	}

	// Reassemble entire file in small chunks
	var rebuilt strings.Builder
	var off int64
	for {
		ch, err := svc.ReadChunk(p1, off, 35, true)
		if err != nil {
			t.Fatalf("ReadChunk at %d failed: %v", off, err)
		}
		if !utf8.ValidString(ch.UTF8Text) {
			t.Fatalf("invalid UTF-8 at offset %d: %q", off, ch.UTF8Text)
		}
		if ch.NextOffset != ch.StartOffset+int64(len(ch.UTF8Text)) {
			t.Fatalf("offset math mismatch: start=%d len=%d next=%d", ch.StartOffset, len(ch.UTF8Text), ch.NextOffset)
		}
		rebuilt.WriteString(ch.UTF8Text)
		off = ch.NextOffset
		if ch.EOF {
			break
		}
	}
	if rebuilt.String() != lines {
		t.Fatalf("reassembled mismatch:\ngot:  %q\nwant: %q", rebuilt.String(), lines)
	}

	// 2. Single long line with NO newline, packed with 3-byte CJK and 4-byte emojis
	cjk := "你好世界🚀测试多字节字符🎉结束"
	p2 := filepath.Join(home, "cjk_nonl.txt")
	if err := os.WriteFile(p2, []byte(cjk), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, align := range []bool{true, false} {
		for _, chunkSize := range []int{5, 7, 11} {
			var out strings.Builder
			var offset int64
			steps := 0
			for {
				steps++
				if steps > 100 {
					t.Fatalf("infinite loop reading cjk (align=%v, chunkSize=%d)", align, chunkSize)
				}
				ch, err := svc.ReadChunk(p2, offset, chunkSize, align)
				if err != nil {
					t.Fatalf("ReadChunk failed: %v", err)
				}
				if !utf8.ValidString(ch.UTF8Text) {
					t.Fatalf("split multi-byte UTF-8 char (align=%v, size=%d, off=%d): %x", align, chunkSize, offset, []byte(ch.UTF8Text))
				}
				if ch.NextOffset != ch.StartOffset+int64(len(ch.UTF8Text)) {
					t.Fatalf("next offset mismatch: %+v", ch)
				}
				out.WriteString(ch.UTF8Text)
				offset = ch.NextOffset
				if ch.EOF {
					break
				}
			}
			if out.String() != cjk {
				t.Fatalf("cjk reassembly mismatch (align=%v, size=%d): got %q, want %q", align, chunkSize, out.String(), cjk)
			}
		}
	}

	// 3. Offset beyond EOF
	eofChunk, err := svc.ReadChunk(p2, 99999, 1024, true)
	if err != nil || !eofChunk.EOF || eofChunk.UTF8Text != "" || eofChunk.NextOffset != 99999 {
		t.Fatalf("unexpected beyond-EOF chunk: %+v, err=%v", eofChunk, err)
	}
}

func TestReadBinary(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)

	// Minimal valid PNG header bytes
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0x00, 0x01, 0x02, 0x03}
	p := filepath.Join(home, "icon.png")
	if err := os.WriteFile(p, pngBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := svc.ReadBinary("~/icon.png", 1024)
	if err != nil {
		t.Fatalf("ReadBinary failed: %v", err)
	}
	if res.MimeType != "image/png" {
		t.Errorf("MimeType = %q, want image/png", res.MimeType)
	}
	if res.SizeBytes != int64(len(pngBytes)) {
		t.Errorf("SizeBytes = %d, want %d", res.SizeBytes, len(pngBytes))
	}
	decoded, err := base64.StdEncoding.DecodeString(res.Base64)
	if err != nil || string(decoded) != string(pngBytes) {
		t.Errorf("base64 round-trip mismatch: %v", err)
	}

	// Truncation check
	trunc, err := svc.ReadBinary("~/icon.png", 4)
	if err != nil || trunc.SizeBytes != 4 {
		t.Fatalf("expected truncated size 4, got %+v, err=%v", trunc, err)
	}
}

func TestWorkspaceFilesAndPreview(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)
	ws := filepath.Join(home, "myproj")
	if err := os.MkdirAll(filepath.Join(ws, "src"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ws, "node_modules", "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "src", "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "node_modules", "pkg", "index.js"), []byte("module.exports={}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "logo.png"), []byte{0x89, 'P', 'N', 'G', 0, 1}, 0o644); err != nil {
		t.Fatal(err)
	}

	files, err := svc.ListWorkspaceFiles(context.Background(), ws, 100)
	if err != nil {
		t.Fatalf("ListWorkspaceFiles failed: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 files (skipping node_modules), got %d: %+v", len(files), files)
	}
	if files[0].Path != "logo.png" || files[1].Path != "src/main.go" {
		t.Errorf("unexpected file list: %+v", files)
	}

	// Text preview
	txt, err := svc.ReadWorkspaceFile(ws, "src/main.go")
	if err != nil {
		t.Fatalf("ReadWorkspaceFile text failed: %v", err)
	}
	if txt.Encoding != "utf8" || txt.MediaType != "text/x-go" || !strings.Contains(txt.Content, "package main") || txt.Truncated {
		t.Errorf("unexpected text preview: %+v", txt)
	}

	// Binary preview
	bin, err := svc.ReadWorkspaceFile(ws, "logo.png")
	if err != nil {
		t.Fatalf("ReadWorkspaceFile binary failed: %v", err)
	}
	if bin.Encoding != "base64" || bin.MediaType != "image/png" || bin.SizeBytes != 6 {
		t.Errorf("unexpected binary preview: %+v", bin)
	}

	// Traversal rejected
	if _, err := svc.ReadWorkspaceFile(ws, "../secret.txt"); err == nil {
		t.Errorf("expected traversal to fail")
	}

	// Symlink escaping workspace rejected
	outside := filepath.Join(home, "outside.txt")
	_ = os.WriteFile(outside, []byte("secret"), 0o644)
	_ = os.Symlink(outside, filepath.Join(ws, "escape.txt"))
	if _, err := svc.ReadWorkspaceFile(ws, "escape.txt"); err == nil {
		t.Errorf("expected symlink escaping workspace to fail")
	}
}

func TestGitStatusAndDiff(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}
	home := t.TempDir()
	svc := NewService(home)
	ctx := context.Background()

	// Non-git directory
	plainDir := filepath.Join(home, "plain")
	if err := os.MkdirAll(plainDir, 0o755); err != nil {
		t.Fatal(err)
	}
	stNonGit, err := svc.GitStatus(ctx, plainDir)
	if err != nil || stNonGit.IsRepo {
		t.Fatalf("expected IsRepo=false for plain dir, got %+v, err=%v", stNonGit, err)
	}
	diffNonGit, err := svc.GitDiff(ctx, plainDir, "")
	if err != nil || diffNonGit != "" {
		t.Fatalf("expected empty diff for plain dir, got %q, err=%v", diffNonGit, err)
	}

	// Real Git repository
	repo := filepath.Join(home, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Tester",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Tester",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}

	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("line1\nline2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "b.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "initial commit")

	// Create staged, unstaged, and untracked changes
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("line1\nline2-edited\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "b.txt"), []byte("hello-staged\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "b.txt")
	if err := os.WriteFile(filepath.Join(repo, "untracked.txt"), []byte("new\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := svc.GitStatus(ctx, repo)
	if err != nil {
		t.Fatalf("GitStatus failed: %v", err)
	}
	if !st.IsRepo || st.Branch != "main" {
		t.Fatalf("unexpected repo/branch: %+v", st)
	}
	if len(st.Staged) != 1 || st.Staged[0] != "b.txt" {
		t.Errorf("Staged = %v, want [b.txt]", st.Staged)
	}
	if len(st.Unstaged) != 1 || st.Unstaged[0] != "a.txt" {
		t.Errorf("Unstaged = %v, want [a.txt]", st.Unstaged)
	}
	if len(st.Untracked) != 1 || st.Untracked[0] != "untracked.txt" {
		t.Errorf("Untracked = %v, want [untracked.txt]", st.Untracked)
	}
	if len(st.Commits) != 1 || st.Commits[0].Message != "initial commit" || st.Commits[0].Author != "Tester" {
		t.Errorf("Commits = %+v", st.Commits)
	}

	// GitDiff full & filtered
	fullDiff, err := svc.GitDiff(ctx, repo, "")
	if err != nil {
		t.Fatalf("GitDiff failed: %v", err)
	}
	if !strings.Contains(fullDiff, "+line2-edited") || !strings.Contains(fullDiff, "+hello-staged") {
		t.Errorf("unexpected full diff:\n%s", fullDiff)
	}

	fileDiff, err := svc.GitDiff(ctx, repo, "a.txt")
	if err != nil {
		t.Fatalf("GitDiff(a.txt) failed: %v", err)
	}
	if !strings.Contains(fileDiff, "+line2-edited") || strings.Contains(fileDiff, "hello-staged") {
		t.Errorf("unexpected file diff:\n%s", fileDiff)
	}

	// ListWorkspaceFiles on git repo should also include untracked non-ignored files
	wsFiles, err := svc.ListWorkspaceFiles(ctx, repo, 50)
	if err != nil {
		t.Fatalf("ListWorkspaceFiles git repo failed: %v", err)
	}
	if len(wsFiles) != 3 {
		t.Errorf("expected 3 git workspace files, got %d: %+v", len(wsFiles), wsFiles)
	}
}

func TestIndexProjects(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)
	root := filepath.Join(home, "Projects")

	mustMkdir := func(parts ...string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(parts...), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mustMkdir(root, "zeta-repo", ".git")
	mustMkdir(root, "alpha-plain")
	mustMkdir(root, "group", "beta-nested", ".git")
	mustMkdir(root, "node_modules", "ignored-pkg")
	mustMkdir(root, ".hidden-dir")

	projects, err := svc.IndexProjects(context.Background(), []string{root}, 2)
	if err != nil {
		t.Fatalf("IndexProjects failed: %v", err)
	}
	if len(projects) != 3 {
		t.Fatalf("expected 3 projects, got %d: %+v", len(projects), projects)
	}
	// Git repos first, sorted alphabetically: beta-nested, zeta-repo, then alpha-plain
	if projects[0].Name != "beta-nested" || !projects[0].IsGitRepo || projects[0].ParentLabel != "~/Projects/group" {
		t.Errorf("projects[0] = %+v", projects[0])
	}
	if projects[1].Name != "zeta-repo" || !projects[1].IsGitRepo || projects[1].ParentLabel != "~/Projects" {
		t.Errorf("projects[1] = %+v", projects[1])
	}
	if projects[2].Name != "alpha-plain" || projects[2].IsGitRepo || projects[2].ParentLabel != "~/Projects" {
		t.Errorf("projects[2] = %+v", projects[2])
	}
}

func TestProbeWorkspaceIcons(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)

	writeFile := func(rel, content string) {
		t.Helper()
		full := filepath.Join(home, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Harmony with foreground.webp
	writeFile("app-harmony/AppScope/app.json5", "{}")
	writeFile("app-harmony/AppScope/resources/base/media/foreground.webp", "RIFFWEBP")

	// Go with text-only SVG
	writeFile("app-go/go.mod", "module example.com/test\n")
	writeFile("app-go/assets/icon.svg", `<svg xmlns="http://www.w3.org/2000/svg"><text x="10" y="20">GO</text></svg>`)

	// Rust with graphic SVG (has <path> + <text>)
	writeFile("app-rust/Cargo.toml", "[package]\n")
	writeFile("app-rust/public/favicon.svg", `<svg xmlns="http://www.w3.org/2000/svg"><path d="M0 0 L10 10"/><text>RS</text></svg>`)

	// Python, Android, Swift, Node
	writeFile("app-py/pyproject.toml", "[project]\n")
	writeFile("app-android/build.gradle.kts", "")
	writeFile("app-swift/Package.swift", "")
	writeFile("app-node/package.json", "{}")

	probes, err := svc.ProbeWorkspaceIcons([]string{
		filepath.Join(home, "app-harmony"),
		filepath.Join(home, "app-go"),
		filepath.Join(home, "app-rust"),
		filepath.Join(home, "app-py"),
		filepath.Join(home, "app-android"),
		filepath.Join(home, "app-swift"),
		filepath.Join(home, "app-node"),
		"/etc", // disallowed, must be skipped silently
	})
	if err != nil {
		t.Fatalf("ProbeWorkspaceIcons failed: %v", err)
	}
	if len(probes) != 7 {
		t.Fatalf("expected 7 probes, got %d: %+v", len(probes), probes)
	}

	byName := make(map[string]WorkspaceIconProbe, len(probes))
	for _, p := range probes {
		byName[filepath.Base(p.Cwd)] = p
	}

	if p := byName["app-harmony"]; p.TechStack != "harmony" || p.IconRel != "AppScope/resources/base/media/foreground.webp" || p.MtimeSec <= 0 || p.SkipTextSvg {
		t.Errorf("unexpected harmony probe: %+v", p)
	}
	if p := byName["app-go"]; p.TechStack != "go" || p.IconRel != "assets/icon.svg" || !p.SkipTextSvg {
		t.Errorf("unexpected go probe: %+v", p)
	}
	if p := byName["app-rust"]; p.TechStack != "rust" || p.IconRel != "public/favicon.svg" || p.SkipTextSvg {
		t.Errorf("unexpected rust probe: %+v", p)
	}
	if byName["app-py"].TechStack != "python" {
		t.Errorf("expected python, got %+v", byName["app-py"])
	}
	if byName["app-android"].TechStack != "android" {
		t.Errorf("expected android, got %+v", byName["app-android"])
	}
	if byName["app-swift"].TechStack != "swift" {
		t.Errorf("expected swift, got %+v", byName["app-swift"])
	}
	if byName["app-node"].TechStack != "node" {
		t.Errorf("expected node, got %+v", byName["app-node"])
	}
}

func TestSqliteQuery(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 binary not found")
	}
	home := t.TempDir()
	svc := NewService(home)
	dbPath := filepath.Join(home, "test.db")

	initCmd := exec.Command("sqlite3", dbPath, "CREATE TABLE sessions (id TEXT, title TEXT); INSERT INTO sessions VALUES ('s1', 'Hello');")
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("sqlite3 init failed: %v\n%s", err, out)
	}

	out, err := svc.SqliteQuery(context.Background(), dbPath, "SELECT id, title FROM sessions;")
	if err != nil {
		t.Fatalf("SqliteQuery failed: %v", err)
	}
	var rows []map[string]string
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("invalid JSON from SqliteQuery: %v (raw=%q)", err, out)
	}
	if len(rows) != 1 || rows[0]["id"] != "s1" || rows[0]["title"] != "Hello" {
		t.Fatalf("unexpected rows: %+v", rows)
	}

	// Reject non-.db/.sqlite extension
	txtPath := filepath.Join(home, "notdb.txt")
	_ = os.WriteFile(txtPath, []byte("hi"), 0o644)
	if _, err := svc.SqliteQuery(context.Background(), txtPath, "SELECT 1;"); err == nil {
		t.Errorf("expected error for non-.db/.sqlite file")
	}

	// Reject disallowed path
	if _, err := svc.SqliteQuery(context.Background(), "/etc/test.db", "SELECT 1;"); err == nil {
		t.Errorf("expected error for disallowed path")
	}

	// Reject dot-commands and mutating SQL
	if _, err := svc.SqliteQuery(context.Background(), dbPath, ".shell echo pwned"); err == nil {
		t.Errorf("expected error for sqlite dot-command")
	}
	if _, err := svc.SqliteQuery(context.Background(), dbPath, "DELETE FROM sessions;"); err == nil {
		t.Errorf("expected error for DELETE query")
	}
}

func TestExecReadOnlyAllowlisted(t *testing.T) {
	home := t.TempDir()
	svc := NewService(home)
	ctx := context.Background()

	// Setup sample files for find and probe tests
	projDir := filepath.Join(home, "demo")
	if err := os.MkdirAll(filepath.Join(projDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "go.mod"), []byte("module demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "rollout-001.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Allowed: find with sort & head
	findCmd := "find '" + projDir + "' -maxdepth 2 -type f -name 'rollout-*.jsonl' 2>/dev/null | sort -r | head -n 6"
	out, err := svc.ExecReadOnlyAllowlisted(ctx, findCmd, 4000)
	if err != nil {
		t.Fatalf("allowlisted find failed: %v", err)
	}
	if !strings.Contains(out, "rollout-001.jsonl") {
		t.Errorf("unexpected find output: %q", out)
	}

	// 2. Allowed: XDG_DATA_HOME probe
	xdgCmd := `if [ -n "$XDG_DATA_HOME" ] && [ -f "$XDG_DATA_HOME/opencode/opencode.db" ]; then echo "$XDG_DATA_HOME/opencode/opencode.db"; fi`
	if _, err := svc.ExecReadOnlyAllowlisted(ctx, xdgCmd, 3000); err != nil {
		t.Fatalf("allowlisted XDG probe failed: %v", err)
	}

	// 3. Allowed: mkdir -p -- under homeDir
	newDir := filepath.Join(home, "created-via-exec")
	mkdirCmd := "mkdir -p -- '" + newDir + "' && printf '%s' '" + newDir + "'"
	mkOut, err := svc.ExecReadOnlyAllowlisted(ctx, mkdirCmd, 4000)
	if err != nil || mkOut != newDir {
		t.Fatalf("allowlisted mkdir failed: out=%q, err=%v", mkOut, err)
	}

	// 4. Allowed: icon probe loop
	iconCmd := `for dir in '` + projDir + `'; do [ -d "$dir" ] || continue; st=""; if [ -f "$dir/go.mod" ]; then st="go"; fi; ic=""; mt="0"; for rel in assets/icon.png; do if [ -f "$dir/$rel" ]; then ic="$rel"; mt=$(stat -f %m "$dir/$rel" 2>/dev/null || stat -c %Y "$dir/$rel" 2>/dev/null || echo 0); break; fi; done; printf '%s\t%s\t%s\t%s\n' "$dir" "$st" "$ic" "$mt"; done`
	iconOut, err := svc.ExecReadOnlyAllowlisted(ctx, iconCmd, 4000)
	if err != nil || !strings.Contains(iconOut, "\tgo\t") {
		t.Fatalf("allowlisted icon probe failed: out=%q, err=%v", iconOut, err)
	}

	// 5. Allowed: project index probe loop
	idxCmd := `c=0; for root in '` + home + `'; do [ -d "$root" ] || continue; for d in "$root"/*; do [ -d "$d" ] || continue; b=$(basename "$d"); case "$b" in node_modules|build|dist|target|.git|Library) continue;; esac; if [ -e "$d/.git" ]; then printf '1\t%s\n' "$d"; else printf '0\t%s\n' "$d"; fi; c=$((c+1)); [ "$c" -ge 90 ] && exit 0; done; done`
	idxOut, err := svc.ExecReadOnlyAllowlisted(ctx, idxCmd, 4000)
	if err != nil || !strings.Contains(idxOut, "1\t"+projDir) {
		t.Fatalf("allowlisted index probe failed: out=%q, err=%v", idxOut, err)
	}

	// 6. Validator accepts agy models
	if err := svc.validateAllowlistedCommand("agy models 2>/dev/null"); err != nil {
		t.Errorf("agy models should be allowlisted: %v", err)
	}

	// 7. Destructive and non-allowlisted commands MUST be rejected
	rejected := []string{
		"rm -rf /tmp/foo",
		"sudo ls",
		"dd if=/dev/zero of=/tmp/a bs=1M count=1",
		"mkfs.ext4 /dev/sda1",
		"shutdown -h now",
		"reboot",
		"curl https://example.com",
		"wget https://example.com",
		"kill -9 1234",
		"chmod 777 " + projDir,
		"chown root " + projDir,
		"mv " + projDir + " /tmp/moved",
		"echo pwn > /tmp/pwn.txt",
		"find '" + projDir + "' -delete",
		"find '" + projDir + "' -exec rm -rf {} \\;",
		"find '" + projDir + "' -type f; rm -rf /",
		"find '" + projDir + "' -type f | xargs rm",
		"find '" + projDir + "' -name $(whoami)",
		"find '" + projDir + "' -name `id`",
		"mkdir -p -- '/etc/evil-herdr'",
		"cat /etc/passwd",
		"sqlite3 -json '" + home + "/a.db' '.shell id'",
	}
	for _, cmd := range rejected {
		if _, err := svc.ExecReadOnlyAllowlisted(ctx, cmd, 2000); err == nil {
			t.Errorf("dangerous/disallowed command was NOT rejected: %q", cmd)
		}
	}
}
