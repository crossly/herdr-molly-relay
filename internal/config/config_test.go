package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadOrCreateTightensPermissions(t *testing.T) {
	t.Run("creates_new_config_with_0600", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.json")

		cfg, resolved, created, err := LoadOrCreate(cfgPath)
		if err != nil {
			t.Fatalf("LoadOrCreate failed: %v", err)
		}
		if resolved != cfgPath || !created {
			t.Fatalf("unexpected metadata: resolved=%q created=%v", resolved, created)
		}
		if len(cfg.Token) < 32 {
			t.Fatalf("expected auto-generated token, got len=%d", len(cfg.Token))
		}

		info, err := os.Stat(cfgPath)
		if err != nil {
			t.Fatalf("stat config: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("created config perm = %#o, want 0600", perm)
		}
	})

	t.Run("tightens_existing_0644_file_to_0600", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.json")

		initial := Config{
			Bind:  "127.0.0.1",
			Port:  18735,
			Token: "0123456789abcdef0123456789abcdef",
		}
		data, err := json.Marshal(initial)
		if err != nil {
			t.Fatalf("marshal initial config: %v", err)
		}
		if err := os.WriteFile(cfgPath, data, 0o644); err != nil {
			t.Fatalf("write initial config: %v", err)
		}
		// Explicitly chmod 0644 to bypass process umask variations.
		if err := os.Chmod(cfgPath, 0o644); err != nil {
			t.Fatalf("chmod 0644: %v", err)
		}

		cfg, resolved, created, err := LoadOrCreate(cfgPath)
		if err != nil {
			t.Fatalf("LoadOrCreate failed: %v", err)
		}
		if resolved != cfgPath || created {
			t.Fatalf("unexpected metadata: resolved=%q created=%v", resolved, created)
		}
		if cfg.Token != initial.Token {
			t.Fatalf("token changed unexpectedly: got %q want %q", cfg.Token, initial.Token)
		}

		info, err := os.Stat(cfgPath)
		if err != nil {
			t.Fatalf("stat config: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("tightened config perm = %#o, want 0600", perm)
		}
	})
}

func TestMaskToken(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{name: "empty", input: "", want: "****"},
		{name: "whitespace", input: "   ", want: "****"},
		{name: "short", input: "secret", want: "****"},
		{name: "eleven_chars", input: "12345678901", want: "****"},
		{name: "twelve_chars", input: "123456789012", want: "1234…9012"},
		{name: "hex_token", input: "abcd1234567890efghijwxyz", want: "abcd…wxyz"},
		{name: "trimmed_token", input: "  abcd1234567890wxyz  ", want: "abcd…wxyz"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MaskToken(tc.input); got != tc.want {
				t.Fatalf("MaskToken(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}
