// SPDX-License-Identifier: BUSL-1.1
package tower

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/towerdb/tower-cli/internal/resp"
)

// Profile represents a saved TowerDB connection target.
type Profile struct {
	Name           string `json:"name"`
	Host           string `json:"host"`
	Port           int    `json:"port"`
	User           string `json:"user,omitempty"`
	Password       string `json:"password,omitempty"`
	TLSCA          string `json:"tls_ca,omitempty"`
	TLSCert        string `json:"tls_cert,omitempty"`
	TLSKey         string `json:"tls_key,omitempty"`
	TLSServerName  string `json:"tls_server_name,omitempty"`
	ClusterRouting bool   `json:"cluster_routing,omitempty"`
	ReadOnly       bool   `json:"read_only,omitempty"`
	Description    string `json:"description,omitempty"`
}

// PublicProfile redacts the password for API responses to browsers.
type PublicProfile struct {
	Name           string `json:"name"`
	Host           string `json:"host"`
	Port           int    `json:"port"`
	User           string `json:"user,omitempty"`
	HasPassword    bool   `json:"has_password"`
	TLSCA          string `json:"tls_ca,omitempty"`
	TLSCert        string `json:"tls_cert,omitempty"`
	TLSKey         string `json:"tls_key,omitempty"`
	TLSServerName  string `json:"tls_server_name,omitempty"`
	TLSEnabled     bool   `json:"tls_enabled"`
	ClusterRouting bool   `json:"cluster_routing"`
	ReadOnly       bool   `json:"read_only"`
	Description    string `json:"description,omitempty"`
	IsDefault      bool   `json:"is_default"`
}

// ToConfig converts a Profile into a resp.Config.
func (p Profile) ToConfig(timeout time.Duration) resp.Config {
	return resp.Config{
		Host:           p.Host,
		Port:           p.Port,
		User:           p.User,
		Password:       p.Password,
		TLSCA:          p.TLSCA,
		TLSCert:        p.TLSCert,
		TLSKey:         p.TLSKey,
		TLSServerName:  p.TLSServerName,
		Timeout:        timeout,
		ClusterRouting: p.ClusterRouting,
		ReadOnly:       p.ReadOnly,
	}
}

// ProfileStore stores saved profiles on disk.
type ProfileStore struct {
	Default  string             `json:"default,omitempty"`
	Profiles map[string]Profile `json:"profiles"`
}

// ProfilesPath returns the path to ~/.config/tower/profiles.json (or $TOWER_CONFIG_DIR/profiles.json).
func ProfilesPath() string {
	if dir := os.Getenv("TOWER_CONFIG_DIR"); dir != "" {
		return filepath.Join(dir, "profiles.json")
	}
	cfgDir, err := os.UserConfigDir()
	if err != nil || cfgDir == "" {
		home, _ := os.UserHomeDir()
		cfgDir = filepath.Join(home, ".config")
	}
	return filepath.Join(cfgDir, "tower", "profiles.json")
}

// LoadProfiles loads saved connection profiles from disk.
func LoadProfiles() (*ProfileStore, error) {
	path := ProfilesPath()
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &ProfileStore{Profiles: make(map[string]Profile)}, nil
		}
		return nil, err
	}
	var store ProfileStore
	if err := json.Unmarshal(data, &store); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if store.Profiles == nil {
		store.Profiles = make(map[string]Profile)
	}
	return &store, nil
}

// Save writes the profile store to disk with 0600 permissions.
func (s *ProfileStore) Save() error {
	path := ProfilesPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ListPublic returns sorted redacted profiles for UI consumption.
func (s *ProfileStore) ListPublic() []PublicProfile {
	names := make([]string, 0, len(s.Profiles))
	for name := range s.Profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]PublicProfile, 0, len(names))
	for _, name := range names {
		p := s.Profiles[name]
		out = append(out, PublicProfile{
			Name:           p.Name,
			Host:           p.Host,
			Port:           p.Port,
			User:           p.User,
			HasPassword:    p.Password != "",
			TLSCA:          p.TLSCA,
			TLSCert:        p.TLSCert,
			TLSKey:         p.TLSKey,
			TLSServerName:  p.TLSServerName,
			TLSEnabled:     p.TLSCA != "" || p.TLSCert != "" || p.TLSKey != "",
			ClusterRouting: p.ClusterRouting,
			ReadOnly:       p.ReadOnly,
			Description:    p.Description,
			IsDefault:      name == s.Default,
		})
	}
	return out
}
