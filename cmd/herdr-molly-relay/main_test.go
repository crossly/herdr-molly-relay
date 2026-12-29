package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/mollystudio/herdr-molly-relay/internal/config"
)

func TestStartupBannerRedactsToken(t *testing.T) {
	const rawToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	cfg := config.Config{
		Bind:       "0.0.0.0",
		Port:       18735,
		Token:      rawToken,
		SocketPath: "/tmp/herdr.sock",
	}

	cases := []struct {
		name  string
		addrs config.DetectedAddresses
	}{
		{
			name: "tailscale_and_lan",
			addrs: config.DetectedAddresses{
				Hostname:     "dev-mac",
				TailscaleIPs: []string{"100.64.10.20"},
				LANIPs:       []string{"192.168.1.42"},
			},
		},
		{
			name: "localhost_only",
			addrs: config.DetectedAddresses{
				Hostname: "dev-mac",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			writeStartupBanner(&buf, cfg, "/tmp/config.json", true, "0.0.0.0:18735", tc.addrs)
			out := buf.String()

			if strings.Contains(out, rawToken) {
				t.Fatalf("startup banner leaked raw token:\n%s", out)
			}
			// Ensure no significant substring of the middle of the token leaks either.
			if strings.Contains(out, rawToken[8:56]) {
				t.Fatalf("startup banner leaked middle of raw token:\n%s", out)
			}
			if strings.Contains(out, "molly-herdr://relay") {
				t.Fatalf("startup banner should not print pairing URI with token:\n%s", out)
			}
			if !strings.Contains(out, config.MaskToken(rawToken)) {
				t.Fatalf("expected masked token %s in banner:\n%s", config.MaskToken(rawToken), out)
			}
			if !strings.Contains(out, `Run "herdr-molly-relay pair" to display the full pairing URI & token`) {
				t.Fatalf("expected pair hint in banner:\n%s", out)
			}
		})
	}
}

func TestBuildLaunchAgentPlist(t *testing.T) {
	home := `/Users/alice&bob`
	exePath := `/Users/alice&bob/bin/herdr-molly-relay <v1>`
	cfgPath := `/Users/alice&bob/.config/herdr-molly-relay/config.json`
	outLog := `/Users/alice&bob/Library/Logs/herdr-molly-relay.log`
	errLog := `/Users/alice&bob/Library/Logs/herdr-molly-relay.err.log`

	plist := buildLaunchAgentPlist(home, exePath, cfgPath, outLog, errLog)

	// Verify ~/.antigravity/bin is included in PATH (XML-escaped).
	expectedAntigravity := xmlEscape(filepath.Join(home, ".antigravity", "bin"))
	if !strings.Contains(plist, expectedAntigravity) {
		t.Fatalf("plist missing ~/.antigravity/bin (%s):\n%s", expectedAntigravity, plist)
	}
	if !strings.Contains(plist, xmlEscape(filepath.Join(home, ".local", "bin"))) {
		t.Fatalf("plist missing ~/.local/bin:\n%s", plist)
	}
	if !strings.Contains(plist, "/opt/homebrew/bin") {
		t.Fatalf("plist missing /opt/homebrew/bin:\n%s", plist)
	}
	// Verify XML escaping of special characters.
	if !strings.Contains(plist, `alice&amp;bob/bin/herdr-molly-relay &lt;v1&gt;`) {
		t.Fatalf("plist did not XML-escape executable path:\n%s", plist)
	}
	if strings.Contains(plist, `alice&bob`) {
		t.Fatalf("plist contains unescaped ampersand:\n%s", plist)
	}

	// Verify the generated plist is valid XML.
	dec := xml.NewDecoder(strings.NewReader(plist))
	for {
		if _, err := dec.Token(); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("generated plist is not valid XML: %v\n%s", err, plist)
		}
	}
}

func TestBuildSystemdUnit(t *testing.T) {
	home := `/home/user%100`
	exePath := `/home/user%100/bin/herdr-molly-relay`
	cfgPath := `/home/user%100/.config/herdr-molly-relay/config%i.json`

	unit := buildSystemdUnit(home, exePath, cfgPath)

	if !strings.Contains(unit, "After=network.target\n") {
		t.Fatalf("systemd unit must use After=network.target:\n%s", unit)
	}
	if strings.Contains(unit, "network-online.target") {
		t.Fatalf("systemd unit must not use network-online.target:\n%s", unit)
	}
	if !strings.Contains(unit, `ExecStart="/home/user%%100/bin/herdr-molly-relay" serve --config "/home/user%%100/.config/herdr-molly-relay/config%%i.json"`) {
		t.Fatalf("systemd unit ExecStart missing %% escaping or quoting:\n%s", unit)
	}
	if !strings.Contains(unit, `Environment="PATH=/home/user%%100/.antigravity/bin:/home/user%%100/.local/bin:/home/user%%100/.cargo/bin:/usr/local/bin:/usr/bin:/bin"`) {
		t.Fatalf("systemd unit Environment missing proper quoting or %% escaping:\n%s", unit)
	}
}

func TestPairJSONOutput(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.json")
	rawTok := "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	cfg := config.Config{
		Bind:       "0.0.0.0",
		Port:       18735,
		Token:      rawTok,
		SocketPath: "/tmp/herdr.sock",
		HerdrBin:   "herdr",
		UploadRoot: "/tmp/herdr-uploads",
	}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	fakeDetect := func() config.DetectedAddresses {
		return config.DetectedAddresses{
			Hostname:     "studio-mac",
			TailscaleIPs: []string{"100.88.1.2"},
			LANIPs:       []string{"192.168.1.50"},
		}
	}

	var buf bytes.Buffer
	if err := runPairTo([]string{"--config", cfgPath, "--json"}, &buf, fakeDetect); err != nil {
		t.Fatalf("runPairTo(--json): %v", err)
	}

	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON from pair --json: %v\nraw: %s", err, buf.String())
	}

	if ok, _ := got["ok"].(bool); !ok {
		t.Fatalf("expected ok=true, got %#v", got["ok"])
	}
	if got["host"] != "100.88.1.2" {
		t.Fatalf("host = %#v, want 100.88.1.2", got["host"])
	}
	if portNum, _ := got["port"].(float64); int(portNum) != 18735 {
		t.Fatalf("port = %#v, want 18735", got["port"])
	}
	if got["token"] != rawTok {
		t.Fatalf("token mismatch: got %#v", got["token"])
	}
	if got["lan_ip"] != "192.168.1.50" {
		t.Fatalf("lan_ip = %#v, want 192.168.1.50", got["lan_ip"])
	}
	if got["tailscale_ip"] != "100.88.1.2" {
		t.Fatalf("tailscale_ip = %#v, want 100.88.1.2", got["tailscale_ip"])
	}
	if got["config_path"] != cfgPath {
		t.Fatalf("config_path = %#v, want %s", got["config_path"], cfgPath)
	}
	uri, _ := got["uri"].(string)
	wantURI := config.BuildPairURI("100.88.1.2", 18735, rawTok, "studio-mac")
	if uri != wantURI {
		t.Fatalf("uri = %q, want %q", uri, wantURI)
	}
}

func TestStatusProbeHost(t *testing.T) {
	tests := []struct {
		bind string
		want string
	}{
		{"", "127.0.0.1"},
		{"   ", "127.0.0.1"},
		{"0.0.0.0", "127.0.0.1"},
		{"::", "127.0.0.1"},
		{"[::]", "127.0.0.1"},
		{"127.0.0.1", "127.0.0.1"},
		{"100.64.1.9", "100.64.1.9"},
		{" 192.168.1.20 ", "192.168.1.20"},
		{"::1", "::1"},
		{"[::1]", "::1"},
	}

	for _, tc := range tests {
		if got := statusProbeHost(tc.bind); got != tc.want {
			t.Errorf("statusProbeHost(%q) = %q, want %q", tc.bind, got, tc.want)
		}
	}
}

func TestRunStatusVerifiesAuthenticated(t *testing.T) {
	const validToken = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		resp := map[string]any{
			"ok":      true,
			"service": "herdr-molly-relay",
		}
		if r.Header.Get("Authorization") == "Bearer "+validToken {
			resp["authenticated"] = true
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	host, portStr, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}

	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.json")
	cfg := config.Config{
		Bind:       host,
		Port:       port,
		Token:      validToken,
		SocketPath: "/tmp/herdr.sock",
		HerdrBin:   "herdr",
		UploadRoot: "/tmp/herdr-uploads",
	}
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	// 1) Matching token succeeds with --json.
	var okBuf bytes.Buffer
	if err := runStatusTo([]string{"--config", cfgPath, "--json"}, &okBuf); err != nil {
		t.Fatalf("expected authenticated status to succeed, got: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(okBuf.Bytes(), &parsed); err != nil {
		t.Fatalf("status --json invalid JSON: %v", err)
	}
	if auth, _ := parsed["authenticated"].(bool); !auth {
		t.Fatalf("expected authenticated=true in JSON output, got: %#v", parsed)
	}

	// 2) Wrong token fails even though /health returns HTTP 200 ok:true without authenticated:true.
	var failBuf bytes.Buffer
	err = runStatusTo([]string{"--config", cfgPath, "--token", "wrong-token", "--json"}, &failBuf)
	if err == nil {
		t.Fatalf("expected error on authentication mismatch, got nil (stdout: %s)", failBuf.String())
	}
	if !strings.Contains(err.Error(), "authentication mismatch") {
		t.Fatalf("expected authentication mismatch error, got: %v", err)
	}
}

func TestEnsureLogFile0600(t *testing.T) {
	tmpDir := t.TempDir()
	logPath := filepath.Join(tmpDir, "herdr-molly-relay.log")

	if err := ensureLogFile0600(logPath); err != nil {
		t.Fatalf("ensureLogFile0600 create: %v", err)
	}
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat log file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("log file mode = %04o, want 0600", perm)
	}

	// Existing file should not be truncated or cause an error.
	if err := os.WriteFile(logPath, []byte("existing"), 0o600); err != nil {
		t.Fatalf("write existing: %v", err)
	}
	if err := ensureLogFile0600(logPath); err != nil {
		t.Fatalf("ensureLogFile0600 existing: %v", err)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read existing: %v", err)
	}
	if string(data) != "existing" {
		t.Fatalf("existing log content modified: %q", string(data))
	}
}
