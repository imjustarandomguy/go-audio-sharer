package config

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// ServerConfig holds persisted audio_server settings.
type ServerConfig struct {
	LatencyMode string `json:"latency_mode"` // "turbo", "low", "normal", "smooth"
}

func DefaultServer() ServerConfig {
	return ServerConfig{
		LatencyMode: "low",
	}
}

// ServerPath returns the server config file location, e.g.
// ~/.config/audio-sharer/server.json.
func ServerPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "audio-sharer", "server.json"), nil
}

func LoadServer() (ServerConfig, error) {
	cfg := DefaultServer()
	p, err := ServerPath()
	if err != nil {
		return cfg, err
	}
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return cfg, err
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}
	if cfg.LatencyMode == "" {
		cfg.LatencyMode = DefaultServer().LatencyMode
	}
	return cfg, nil
}

func (c ServerConfig) Save() error {
	p, err := ServerPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(p, data, 0o644)
}
