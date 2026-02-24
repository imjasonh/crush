package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFile(t *testing.T) {
	dir := t.TempDir()

	t.Run("valid config", func(t *testing.T) {
		path := filepath.Join(dir, "valid.toml")
		os.WriteFile(path, []byte(`
[network]
allow = ["github.com", "10.0.0.0/8"]
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Network.Allow) != 2 {
			t.Fatalf("got %d allow entries, want 2", len(cfg.Network.Allow))
		}
		if cfg.Network.Allow[0] != "github.com" {
			t.Fatalf("got %q, want %q", cfg.Network.Allow[0], "github.com")
		}
	})

	t.Run("empty allow", func(t *testing.T) {
		path := filepath.Join(dir, "empty.toml")
		os.WriteFile(path, []byte(`
[network]
allow = []
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Network.Allow == nil {
			t.Fatal("allow should be non-nil empty slice")
		}
		if len(cfg.Network.Allow) != 0 {
			t.Fatalf("got %d allow entries, want 0", len(cfg.Network.Allow))
		}
	})

	t.Run("no network section", func(t *testing.T) {
		path := filepath.Join(dir, "nonet.toml")
		os.WriteFile(path, []byte(`# empty config
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Network.Allow != nil {
			t.Fatalf("allow should be nil, got %v", cfg.Network.Allow)
		}
	})

	t.Run("missing file", func(t *testing.T) {
		_, err := loadFile(filepath.Join(dir, "nope.toml"))
		if !os.IsNotExist(err) {
			t.Fatalf("expected os.ErrNotExist, got %v", err)
		}
	})

	t.Run("env set and passthrough", func(t *testing.T) {
		path := filepath.Join(dir, "env.toml")
		os.WriteFile(path, []byte(`
[env]
passthrough = ["HOME", "GOPATH"]

[env.set]
FOO = "bar"
BAZ = "qux"
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Env.Set["FOO"] != "bar" {
			t.Fatalf("got FOO=%q, want %q", cfg.Env.Set["FOO"], "bar")
		}
		if cfg.Env.Set["BAZ"] != "qux" {
			t.Fatalf("got BAZ=%q, want %q", cfg.Env.Set["BAZ"], "qux")
		}
		if len(cfg.Env.Passthrough) != 2 {
			t.Fatalf("got %d passthrough entries, want 2", len(cfg.Env.Passthrough))
		}
		if cfg.Env.Passthrough[0] != "HOME" {
			t.Fatalf("got passthrough[0]=%q, want %q", cfg.Env.Passthrough[0], "HOME")
		}
	})

	t.Run("init scripts", func(t *testing.T) {
		path := filepath.Join(dir, "init.toml")
		os.WriteFile(path, []byte(`
[init]
scripts = [
  "containerd &",
  "dockerd --storage-driver=fuse-overlayfs &",
  "sleep 3",
]
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Init.Scripts) != 3 {
			t.Fatalf("got %d init scripts, want 3", len(cfg.Init.Scripts))
		}
		if cfg.Init.Scripts[0] != "containerd &" {
			t.Fatalf("got init[0]=%q, want %q", cfg.Init.Scripts[0], "containerd &")
		}
	})

	t.Run("no init section", func(t *testing.T) {
		path := filepath.Join(dir, "noinit.toml")
		os.WriteFile(path, []byte(`# empty
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Init.Scripts != nil {
			t.Fatalf("init scripts should be nil, got %v", cfg.Init.Scripts)
		}
	})

	t.Run("env only passthrough", func(t *testing.T) {
		path := filepath.Join(dir, "pass.toml")
		os.WriteFile(path, []byte(`
[env]
passthrough = ["TERM"]
`), 0o644)

		cfg, err := loadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Env.Set) != 0 {
			t.Fatalf("got %d set entries, want 0", len(cfg.Env.Set))
		}
		if len(cfg.Env.Passthrough) != 1 {
			t.Fatalf("got %d passthrough entries, want 1", len(cfg.Env.Passthrough))
		}
	})
}
