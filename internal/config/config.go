package config

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/BurntSushi/toml"
)

type Config struct {
	Network   NetworkConfig   `toml:"network"`
	Env       EnvConfig       `toml:"env"`
	Workspace WorkspaceConfig `toml:"workspace"`
}

type WorkspaceConfig struct {
	Name    string   `toml:"name"`
	Persist []string `toml:"persist"`
}

type NetworkConfig struct {
	Allow []string `toml:"allow"`
}

type EnvConfig struct {
	Set         map[string]string `toml:"set"`
	Passthrough []string          `toml:"passthrough"`
}

// Load reads config from ./crush.toml, falling back to
// ~/.config/crush/config.toml. If neither exists, it returns
// a zero-value Config (no restrictions).
func Load() (*Config, error) {
	paths := []string{"crush.toml"}
	if home, err := os.UserHomeDir(); err == nil {
		paths = append(paths, filepath.Join(home, ".config", "crush", "config.toml"))
	}

	for _, p := range paths {
		cfg, err := loadFile(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		return cfg, nil
	}
	return &Config{}, nil
}

func loadFile(path string) (*Config, error) {
	var cfg Config
	_, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	return &cfg, nil
}
