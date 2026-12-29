package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/mollystudio/herdr-molly-relay/internal/protocol"
)

const (
	DefaultBind           = "0.0.0.0"
	DefaultPort           = 18735
	DefaultUploadRoot     = "/tmp/herdr-uploads"
	DefaultMaxUploadBytes = 50 * 1024 * 1024 // 50 MiB
)

// Config holds the persistent relay daemon configuration stored at
// ~/.config/herdr-molly-relay/config.json (0600).
type Config struct {
	Bind            string `json:"bind"`
	Port            int    `json:"port"`
	Token           string `json:"token"`
	SocketPath      string `json:"socket_path"`
	HerdrBin        string `json:"herdr_bin"`
	UploadRoot      string `json:"upload_root"`
	MaxUploadBytes  int64  `json:"max_upload_bytes,omitempty"`
	AllowQueryToken bool   `json:"allow_query_token,omitempty"`
}

// DetectedAddresses summarizes host network addresses suitable for pairing.
type DetectedAddresses struct {
	Hostname     string   `json:"hostname"`
	TailscaleIPs []string `json:"tailscale_ips"`
	LANIPs       []string `json:"lan_ips"`
}

// PreferredHost returns the best host address for mobile clients (Tailscale > LAN > loopback).
func (d DetectedAddresses) PreferredHost() string {
	if len(d.TailscaleIPs) > 0 {
		return d.TailscaleIPs[0]
	}
	if len(d.LANIPs) > 0 {
		return d.LANIPs[0]
	}
	return "127.0.0.1"
}

// DefaultConfigPath returns ~/.config/herdr-molly-relay/config.json.
func DefaultConfigPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".config", "herdr-molly-relay", "config.json"), nil
}

// DefaultSocketPath returns ~/.config/herdr/herdr.sock.
func DefaultSocketPath() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(".config", "herdr", "herdr.sock")
	}
	return filepath.Join(home, ".config", "herdr", "herdr.sock")
}

// ResolveHerdrBin locates the herdr binary from PATH or common user install paths.
func ResolveHerdrBin() string {
	if p, err := exec.LookPath("herdr"); err == nil && p != "" {
		return p
	}
	candidates := []string{}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".local", "bin", "herdr"),
			filepath.Join(home, ".cargo", "bin", "herdr"),
		)
	}
	candidates = append(candidates,
		"/opt/homebrew/bin/herdr",
		"/usr/local/bin/herdr",
	)
	for _, cand := range candidates {
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".local", "bin", "herdr")
	}
	return "herdr"
}

// Default returns a Config populated with standard defaults (without a token).
func Default() Config {
	return Config{
		Bind:           DefaultBind,
		Port:           DefaultPort,
		SocketPath:     DefaultSocketPath(),
		HerdrBin:       ResolveHerdrBin(),
		UploadRoot:     DefaultUploadRoot,
		MaxUploadBytes: DefaultMaxUploadBytes,
	}
}

// ApplyDefaults fills any unset fields with sensible defaults.
func (c *Config) ApplyDefaults() {
	def := Default()
	if strings.TrimSpace(c.Bind) == "" {
		c.Bind = def.Bind
	}
	if c.Port <= 0 || c.Port > 65535 {
		c.Port = def.Port
	}
	if strings.TrimSpace(c.SocketPath) == "" {
		c.SocketPath = def.SocketPath
	}
	if strings.TrimSpace(c.HerdrBin) == "" {
		c.HerdrBin = def.HerdrBin
	}
	if strings.TrimSpace(c.UploadRoot) == "" {
		c.UploadRoot = def.UploadRoot
	}
	if c.MaxUploadBytes <= 0 {
		c.MaxUploadBytes = def.MaxUploadBytes
	}
}

// LoadOrCreate reads the config file at path (or DefaultConfigPath if empty),
// applies defaults, auto-generates a 32-byte hex token if missing, and persists
// the file with 0600 permissions whenever created or updated with a new token.
func LoadOrCreate(path string) (Config, string, bool, error) {
	if strings.TrimSpace(path) == "" {
		var err error
		path, err = DefaultConfigPath()
		if err != nil {
			return Config{}, "", false, err
		}
	}

	cfg := Default()
	created := false
	needsSave := false

	raw, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return Config{}, path, false, fmt.Errorf("read config %s: %w", path, err)
		}
		created = true
		needsSave = true
	} else {
		if info, statErr := os.Stat(path); statErr == nil && info.Mode().Perm()&0o077 != 0 {
			if chmodErr := os.Chmod(path, 0o600); chmodErr != nil {
				return Config{}, path, false, fmt.Errorf("tighten config permissions %s: %w", path, chmodErr)
			}
		}
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return Config{}, path, false, fmt.Errorf("parse config %s: %w", path, err)
		}
		cfg.ApplyDefaults()
	}

	if strings.TrimSpace(cfg.Token) == "" {
		tok, err := protocol.GenerateToken(32)
		if err != nil {
			return Config{}, path, created, fmt.Errorf("generate token: %w", err)
		}
		cfg.Token = tok
		needsSave = true
	}

	if needsSave {
		if err := Save(path, cfg); err != nil {
			return Config{}, path, created, err
		}
	}

	return cfg, path, created, nil
}

// Save writes cfg to path atomically with 0600 file mode and 0700 parent directory.
func Save(path string, cfg Config) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config dir %s: %w", dir, err)
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	data = append(data, '\n')

	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write temp config %s: %w", tmp, err)
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("chmod temp config %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("replace config %s: %w", path, err)
	}
	return nil
}

// DetectBestAddresses inspects active network interfaces to classify Tailscale
// CGNAT (100.64.0.0/10) IPv4 addresses and RFC1918 LAN private IPv4 addresses.
func DetectBestAddresses() DetectedAddresses {
	hostname, _ := os.Hostname()
	hostname = strings.TrimSuffix(strings.TrimSpace(hostname), ".local")

	out := DetectedAddresses{
		Hostname: hostname,
	}

	ifaces, err := net.Interfaces()
	if err != nil {
		return out
	}

	tsSeen := make(map[string]struct{})
	lanSeen := make(map[string]struct{})

	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			var ip net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}
			if ip == nil {
				continue
			}
			v4 := ip.To4()
			if v4 == nil || v4.IsLoopback() || v4.IsLinkLocalUnicast() {
				continue
			}
			ipStr := v4.String()
			if isTailscaleIPv4(v4) {
				if _, ok := tsSeen[ipStr]; !ok {
					tsSeen[ipStr] = struct{}{}
					out.TailscaleIPs = append(out.TailscaleIPs, ipStr)
				}
			} else if isPrivateLANIPv4(v4) {
				if _, ok := lanSeen[ipStr]; !ok {
					lanSeen[ipStr] = struct{}{}
					out.LANIPs = append(out.LANIPs, ipStr)
				}
			}
		}
	}

	sort.Strings(out.TailscaleIPs)
	sort.Strings(out.LANIPs)
	return out
}

// isTailscaleIPv4 reports whether v4 falls in the Tailscale CGNAT range 100.64.0.0/10.
func isTailscaleIPv4(v4 net.IP) bool {
	return len(v4) == 4 && v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127
}

// isPrivateLANIPv4 reports whether v4 is in RFC1918 private space
// (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16).
func isPrivateLANIPv4(v4 net.IP) bool {
	if len(v4) != 4 {
		return false
	}
	if v4[0] == 10 {
		return true
	}
	if v4[0] == 172 && v4[1] >= 16 && v4[1] <= 31 {
		return true
	}
	if v4[0] == 192 && v4[1] == 168 {
		return true
	}
	return false
}

// MaskToken redacts a bearer token for safe display in logs and banners.
// Tokens with at least 12 characters keep the first 4 and last 4 runes separated by "…";
// shorter or empty tokens return "****".
func MaskToken(token string) string {
	token = strings.TrimSpace(token)
	runes := []rune(token)
	if len(runes) < 12 {
		return "****"
	}
	return string(runes[:4]) + "…" + string(runes[len(runes)-4:])
}

// BuildPairURI formats a Molly Herdr relay pairing deep link:
// molly-herdr://relay?host=<hostAddr>:<port>&token=<token>&label=<urlEncodedLabel>
func BuildPairURI(hostAddr string, port int, token string, label string) string {
	hostPort := net.JoinHostPort(strings.TrimSpace(hostAddr), strconv.Itoa(port))
	return fmt.Sprintf(
		"molly-herdr://relay?host=%s&token=%s&label=%s",
		hostPort,
		url.QueryEscape(token),
		url.QueryEscape(label),
	)
}
