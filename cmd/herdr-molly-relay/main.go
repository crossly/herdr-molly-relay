package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mollystudio/herdr-molly-relay/internal/blob"
	"github.com/mollystudio/herdr-molly-relay/internal/config"
	"github.com/mollystudio/herdr-molly-relay/internal/herdr"
	"github.com/mollystudio/herdr-molly-relay/internal/hostsvc"
	"github.com/mollystudio/herdr-molly-relay/internal/protocol"
	"github.com/mollystudio/herdr-molly-relay/internal/pty"
	"github.com/mollystudio/herdr-molly-relay/internal/transcript"
	"github.com/mollystudio/herdr-molly-relay/internal/ws"
)

const (
	launchAgentLabel = "dev.mollystudio.herdr-relay"
	systemdUnitName  = "herdr-molly-relay.service"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[herdr-molly-relay] ")

	args := os.Args[1:]
	cmd := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		cmd = args[0]
		args = args[1:]
	}

	var err error
	switch cmd {
	case "serve":
		err = runServe(args)
	case "pair":
		err = runPair(args)
	case "status":
		err = runStatus(args)
	case "install-service":
		err = runInstallService(args)
	case "version":
		fmt.Printf("herdr-molly-relay %s (protocol %d)\n", protocol.RelayVersion, protocol.RelayProtocol)
	case "help", "-h", "--help":
		printUsage()
	default:
		printUsage()
		err = fmt.Errorf("unknown subcommand: %s", cmd)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Printf(`herdr-molly-relay %s (protocol %d)

Usage:
  herdr-molly-relay [serve] [flags]      Start the relay daemon (default)
  herdr-molly-relay pair [flags]         Print Tailscale & LAN pairing URIs
  herdr-molly-relay status [flags]       Query live health from local relay
  herdr-molly-relay install-service      Install macOS LaunchAgent or Linux systemd unit
  herdr-molly-relay version              Print relay version
`, protocol.RelayVersion, protocol.RelayProtocol)
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	configPath := fs.String("config", "", "Path to config.json (default ~/.config/herdr-molly-relay/config.json)")
	bind := fs.String("bind", "", "Bind address (default from config or 0.0.0.0)")
	port := fs.Int("port", 0, "Listen port (default from config or 18735)")
	sock := fs.String("sock", "", "herdr UNIX socket path")
	herdrBin := fs.String("herdr-bin", "", "Path to herdr binary")
	token := fs.String("token", "", "Override Bearer auth token")
	allowQueryToken := fs.Bool("allow-query-token", false, "Allow ?token= query auth in addition to Authorization header")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, resolvedPath, created, err := config.LoadOrCreate(*configPath)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*bind) != "" {
		cfg.Bind = strings.TrimSpace(*bind)
	}
	if *port > 0 {
		cfg.Port = *port
	}
	if strings.TrimSpace(*sock) != "" {
		cfg.SocketPath = strings.TrimSpace(*sock)
	}
	if strings.TrimSpace(*herdrBin) != "" {
		cfg.HerdrBin = strings.TrimSpace(*herdrBin)
	}
	if strings.TrimSpace(*token) != "" {
		cfg.Token = strings.TrimSpace(*token)
	}
	if flagWasSet(fs, "allow-query-token") {
		cfg.AllowQueryToken = *allowQueryToken
	}

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	herdrClient := herdr.NewClient(cfg.SocketPath, cfg.HerdrBin)
	ensureCtx, cancelEnsure := context.WithTimeout(rootCtx, 10*time.Second)
	if err := herdrClient.EnsureServer(ensureCtx); err != nil {
		log.Printf("warning: herdr EnsureServer did not succeed immediately: %v (will keep retrying)", err)
	} else {
		log.Printf("herdr server ready at %s", herdrClient.SocketPath())
	}
	cancelEnsure()

	hostService := hostsvc.NewService("")
	ptyManager := pty.NewManager(cfg.HerdrBin)
	blobHandler := blob.NewHandler(cfg.UploadRoot, cfg.MaxUploadBytes, hostService.ResolveAllowedPath)

	var gw *ws.Gateway
	watcher, err := transcript.NewWatcher(func(ev transcript.DeltaEvent) {
		if gw != nil {
			gw.BroadcastEvent("transcript.delta", ev)
		}
	})
	if err != nil {
		return fmt.Errorf("start transcript watcher: %w", err)
	}
	defer func() {
		if err := watcher.Close(); err != nil {
			log.Printf("transcript watcher close: %v", err)
		}
	}()

	gw = ws.NewGateway(ws.GatewayConfig{
		Token:           cfg.Token,
		AllowQueryToken: cfg.AllowQueryToken,
		Herdr:           &herdrAdapter{client: herdrClient},
		Host:            &hostAdapter{svc: hostService},
		Watcher:         watcher,
		Pty:             &ptyAdapter{mgr: ptyManager},
		Blob:            blobHandler,
		Logger:          log.Default(),
	})

	herdrClient.StartEventLoop(rootCtx, func(eventKind string, payload json.RawMessage) {
		gw.BroadcastEvent(eventKind, payload)
	})

	listenAddr := net.JoinHostPort(cfg.Bind, strconv.Itoa(cfg.Port))
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}

	srv := &http.Server{
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	printStartupBanner(cfg, resolvedPath, created, listenAddr)

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		gw.CloseAll()
		return err
	case <-rootCtx.Done():
		log.Printf("shutting down gracefully...")
		gw.CloseAll()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("http shutdown: %w", err)
		}
		return nil
	}
}

func runPair(args []string) error {
	fs := flag.NewFlagSet("pair", flag.ContinueOnError)
	configPath := fs.String("config", "", "Path to config.json")
	port := fs.Int("port", 0, "Override port in pairing URI")
	token := fs.String("token", "", "Override token in pairing URI")
	label := fs.String("label", "", "Custom label for this host (default hostname)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, resolvedPath, created, err := config.LoadOrCreate(*configPath)
	if err != nil {
		return err
	}
	if *port > 0 {
		cfg.Port = *port
	}
	if strings.TrimSpace(*token) != "" {
		cfg.Token = strings.TrimSpace(*token)
	}

	addrs := config.DetectBestAddresses()
	hostLabel := strings.TrimSpace(*label)
	if hostLabel == "" {
		hostLabel = addrs.Hostname
	}
	if hostLabel == "" {
		hostLabel = "herdr-host"
	}

	fmt.Printf("Config: %s", resolvedPath)
	if created {
		fmt.Printf(" (created)")
	}
	fmt.Println()
	fmt.Printf("Port:   %d\n\n", cfg.Port)

	if len(addrs.TailscaleIPs) > 0 {
		fmt.Println("Tailscale (recommended):")
		for _, ip := range addrs.TailscaleIPs {
			fmt.Printf("  %s\n", config.BuildPairURI(ip, cfg.Port, cfg.Token, hostLabel))
		}
		fmt.Println()
	}
	if len(addrs.LANIPs) > 0 {
		fmt.Println("LAN:")
		for _, ip := range addrs.LANIPs {
			fmt.Printf("  %s\n", config.BuildPairURI(ip, cfg.Port, cfg.Token, hostLabel))
		}
		fmt.Println()
	}
	if len(addrs.TailscaleIPs) == 0 && len(addrs.LANIPs) == 0 {
		fmt.Println("Localhost (no Tailscale or LAN IPv4 detected):")
		fmt.Printf("  %s\n", config.BuildPairURI("127.0.0.1", cfg.Port, cfg.Token, hostLabel))
	}
	return nil
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	configPath := fs.String("config", "", "Path to config.json")
	port := fs.Int("port", 0, "Override local relay port")
	token := fs.String("token", "", "Override Bearer token")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, _, _, err := config.LoadOrCreate(*configPath)
	if err != nil {
		return err
	}
	if *port > 0 {
		cfg.Port = *port
	}
	if strings.TrimSpace(*token) != "" {
		cfg.Token = strings.TrimSpace(*token)
	}

	healthURL := fmt.Sprintf("http://127.0.0.1:%d/health", cfg.Port)
	req, err := http.NewRequest(http.MethodGet, healthURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Token)

	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("relay unreachable at %s: %w", healthURL, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read status response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("relay returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err != nil {
		fmt.Println(strings.TrimSpace(string(body)))
		return nil
	}
	pretty, err := json.MarshalIndent(parsed, "", "  ")
	if err != nil {
		fmt.Println(strings.TrimSpace(string(body)))
		return nil
	}
	fmt.Printf("Relay status (%s):\n%s\n", healthURL, string(pretty))
	return nil
}

func runInstallService(args []string) error {
	fs := flag.NewFlagSet("install-service", flag.ContinueOnError)
	configPath := fs.String("config", "", "Path to config.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	_, resolvedCfgPath, _, err := config.LoadOrCreate(*configPath)
	if err != nil {
		return err
	}

	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable path: %w", err)
	}
	if realExe, err := filepath.EvalSymlinks(exePath); err == nil {
		exePath = realExe
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolve home directory: %w", err)
	}

	switch runtime.GOOS {
	case "darwin":
		agentsDir := filepath.Join(home, "Library", "LaunchAgents")
		logsDir := filepath.Join(home, "Library", "Logs")
		if err := os.MkdirAll(agentsDir, 0o755); err != nil {
			return fmt.Errorf("create LaunchAgents dir: %w", err)
		}
		if err := os.MkdirAll(logsDir, 0o755); err != nil {
			return fmt.Errorf("create Logs dir: %w", err)
		}
		plistPath := filepath.Join(agentsDir, launchAgentLabel+".plist")
		outLog := filepath.Join(logsDir, "herdr-molly-relay.log")
		errLog := filepath.Join(logsDir, "herdr-molly-relay.err.log")
		pathEnv := strings.Join([]string{
			filepath.Join(home, ".local", "bin"),
			filepath.Join(home, ".cargo", "bin"),
			"/opt/homebrew/bin",
			"/usr/local/bin",
			"/usr/bin",
			"/bin",
		}, ":")

		plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>%s</string>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
    <string>serve</string>
    <string>--config</string>
    <string>%s</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>%s</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>%s</string>
  <key>StandardErrorPath</key>
  <string>%s</string>
</dict>
</plist>
`, xmlEscape(launchAgentLabel), xmlEscape(exePath), xmlEscape(resolvedCfgPath), xmlEscape(pathEnv), xmlEscape(outLog), xmlEscape(errLog))

		if err := os.WriteFile(plistPath, []byte(plist), 0o644); err != nil {
			return fmt.Errorf("write plist %s: %w", plistPath, err)
		}
		fmt.Printf("Installed macOS LaunchAgent: %s\n", plistPath)
		fmt.Printf("Logs: %s\n\n", outLog)
		fmt.Println("Run to start now and enable on login:")
		fmt.Printf("  launchctl unload %q 2>/dev/null || true\n", plistPath)
		fmt.Printf("  launchctl load -w %q\n", plistPath)
		return nil

	case "linux":
		unitDir := filepath.Join(home, ".config", "systemd", "user")
		if err := os.MkdirAll(unitDir, 0o755); err != nil {
			return fmt.Errorf("create systemd user dir: %w", err)
		}
		unitPath := filepath.Join(unitDir, systemdUnitName)
		pathEnv := strings.Join([]string{
			filepath.Join(home, ".local", "bin"),
			filepath.Join(home, ".cargo", "bin"),
			"/usr/local/bin",
			"/usr/bin",
			"/bin",
		}, ":")

		unit := fmt.Sprintf(`[Unit]
Description=Molly Herdr Relay Daemon
After=network-online.target

[Service]
Type=simple
ExecStart=%q serve --config %q
Environment=PATH=%s
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
`, exePath, resolvedCfgPath, pathEnv)

		if err := os.WriteFile(unitPath, []byte(unit), 0o644); err != nil {
			return fmt.Errorf("write systemd unit %s: %w", unitPath, err)
		}
		fmt.Printf("Installed Linux systemd user unit: %s\n\n", unitPath)
		fmt.Println("Run to start now and enable on login:")
		fmt.Printf("  systemctl --user daemon-reload && systemctl --user enable --now %s\n", systemdUnitName)
		return nil

	default:
		return fmt.Errorf("install-service is not supported on %s", runtime.GOOS)
	}
}

func printStartupBanner(cfg config.Config, cfgPath string, created bool, listenAddr string) {
	addrs := config.DetectBestAddresses()
	label := addrs.Hostname
	if label == "" {
		label = "herdr-host"
	}

	fmt.Printf("herdr-molly-relay %s (protocol %d)\n", protocol.RelayVersion, protocol.RelayProtocol)
	if created {
		fmt.Printf("Config:    %s (generated with new 32-byte token)\n", cfgPath)
	} else {
		fmt.Printf("Config:    %s\n", cfgPath)
	}
	fmt.Printf("Listening: http://%s (ws: /v1/ws, health: /health)\n", listenAddr)
	fmt.Printf("Socket:    %s\n", cfg.SocketPath)

	if len(addrs.TailscaleIPs) > 0 {
		fmt.Println("\nTailscale endpoints:")
		for _, ip := range addrs.TailscaleIPs {
			fmt.Printf("  http://%s:%d\n", ip, cfg.Port)
			fmt.Printf("  Pair URI: %s\n", config.BuildPairURI(ip, cfg.Port, cfg.Token, label))
		}
	}
	if len(addrs.LANIPs) > 0 {
		fmt.Println("\nLAN endpoints:")
		for _, ip := range addrs.LANIPs {
			fmt.Printf("  http://%s:%d\n", ip, cfg.Port)
			fmt.Printf("  Pair URI: %s\n", config.BuildPairURI(ip, cfg.Port, cfg.Token, label))
		}
	}
	if len(addrs.TailscaleIPs) == 0 && len(addrs.LANIPs) == 0 {
		fmt.Printf("\nLocal endpoint:\n  http://127.0.0.1:%d\n", cfg.Port)
		fmt.Printf("  Pair URI: %s\n", config.BuildPairURI("127.0.0.1", cfg.Port, cfg.Token, label))
	}
	fmt.Println()
}

func flagWasSet(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func xmlEscape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// --- Thin adapters bridging concrete packages to internal/ws narrow interfaces ---

type herdrAdapter struct {
	client *herdr.Client
}

func (a *herdrAdapter) Ping(ctx context.Context) (ws.HerdrPingInfo, error) {
	info, err := a.client.Ping(ctx)
	if err != nil {
		return ws.HerdrPingInfo{}, err
	}
	if info == nil {
		return ws.HerdrPingInfo{}, nil
	}
	return ws.HerdrPingInfo{
		Version:  info.Version,
		Protocol: info.Protocol,
	}, nil
}

func (a *herdrAdapter) Call(ctx context.Context, method string, params json.RawMessage, session string) (json.RawMessage, error) {
	return a.client.Call(ctx, method, params, session)
}

func (a *herdrAdapter) ListSessions(ctx context.Context) (any, error) {
	return a.client.ListSessions(ctx)
}

type hostAdapter struct {
	svc *hostsvc.Service
}

func (a *hostAdapter) HomeDir() string                          { return a.svc.HomeDir() }
func (a *hostAdapter) Stat(p string) (any, error)               { return a.svc.Stat(p) }
func (a *hostAdapter) ListDir(p string) (any, error)            { return a.svc.ListDir(p) }
func (a *hostAdapter) ReadChunk(p string, off int64, max int, align bool) (any, error) {
	return a.svc.ReadChunk(p, off, max, align)
}
func (a *hostAdapter) ReadBinary(p string, max int) (any, error) { return a.svc.ReadBinary(p, max) }
func (a *hostAdapter) Mkdir(p string) (any, error)               { return a.svc.Mkdir(p) }
func (a *hostAdapter) ListWorkspaceFiles(ctx context.Context, cwd string, max int) (any, error) {
	return a.svc.ListWorkspaceFiles(ctx, cwd, max)
}
func (a *hostAdapter) ReadWorkspaceFile(cwd, rel string) (any, error) {
	return a.svc.ReadWorkspaceFile(cwd, rel)
}
func (a *hostAdapter) GitStatus(ctx context.Context, cwd string) (any, error) {
	return a.svc.GitStatus(ctx, cwd)
}
func (a *hostAdapter) GitDiff(ctx context.Context, cwd, fp string) (any, error) {
	return a.svc.GitDiff(ctx, cwd, fp)
}
func (a *hostAdapter) IndexProjects(ctx context.Context, roots []string, maxDepth int) (any, error) {
	return a.svc.IndexProjects(ctx, roots, maxDepth)
}
func (a *hostAdapter) ProbeWorkspaceIcons(cwds []string) (any, error) {
	return a.svc.ProbeWorkspaceIcons(cwds)
}
func (a *hostAdapter) SqliteQuery(ctx context.Context, dbPath, sql string) (any, error) {
	return a.svc.SqliteQuery(ctx, dbPath, sql)
}
func (a *hostAdapter) ExecReadOnlyAllowlisted(ctx context.Context, cmd string, timeoutMs int) (any, error) {
	return a.svc.ExecReadOnlyAllowlisted(ctx, cmd, timeoutMs)
}

type ptyAdapter struct {
	mgr *pty.Manager
}

func (a *ptyAdapter) Open(ctx context.Context, sid, paneID string, cols, rows int, takeover bool, onFrame func(protocol.Envelope)) error {
	return a.mgr.Open(ctx, sid, paneID, cols, rows, takeover, pty.FrameCallback(onFrame))
}
func (a *ptyAdapter) SendInput(sid, data string) error      { return a.mgr.SendInput(sid, data) }
func (a *ptyAdapter) SendKeys(sid string, keys []string) error { return a.mgr.SendKeys(sid, keys) }
func (a *ptyAdapter) Resize(sid string, cols, rows int) error  { return a.mgr.Resize(sid, cols, rows) }
func (a *ptyAdapter) Scroll(sid, dir string, lines int) error  { return a.mgr.Scroll(sid, dir, lines) }
func (a *ptyAdapter) Close(sid string)                         { a.mgr.Close(sid) }
func (a *ptyAdapter) CloseAll()                                { a.mgr.CloseAll() }
