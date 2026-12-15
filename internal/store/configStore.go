package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/killbane1232/huginn-messenger/internal/config"
)

const (
	ConfigCryptoKeys    = "crypto_keys"
	ConfigUsername      = "username"
	ConfigMuninn        = "muninn"
	ConfigMuninnServers = "muninn_servers"
	ConfigPeerID        = "peer_id"
	ConfigChunkTTL      = "chunk_ttl"
	ConfigPeerFlag      = "peer_flag"
)

var ErrConfigNotFound = errors.New("config value not found")

func (s *SQLiteStore) GetConfigValue(name string) (string, error) {
	var value string
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.QueryRow(`SELECT value FROM config_values WHERE name = ?`, name).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrConfigNotFound
	}
	return value, err
}

const setConfigSQL = `INSERT INTO config_values (name, value) VALUES (?, ?)
			ON CONFLICT(name) DO UPDATE SET value = excluded.value`

func (s *SQLiteStore) SetConfigValue(name, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		setConfigSQL,
		name, value,
	)
	return err
}

func (s *SQLiteStore) GetKeysJSON() (string, error) {
	return s.GetConfigValue(ConfigCryptoKeys)
}

func (s *SQLiteStore) SaveKeysJSON(data string) error {
	return s.SetConfigValue(ConfigCryptoKeys, data)
}

// A single statement reads a consistent snapshot, including when another
// process is replacing the active directory and its fallback addresses.
func (s *SQLiteStore) LoadAppConfig() (*config.Config, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT name, value FROM config_values WHERE name IN (?,?,?,?,?,?,?)`,
		"rns_config", ConfigUsername, ConfigMuninn, ConfigMuninnServers, ConfigPeerID, ConfigChunkTTL, ConfigPeerFlag)
	if err != nil {
		return nil, fmt.Errorf("read app configuration: %w", err)
	}
	defer rows.Close()
	cfg := &config.Config{}
	found := false
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, fmt.Errorf("read config field: %w", err)
		}
		found = true
		switch name {
		case "rns_config":
			cfg.RNSConfig = value
		case ConfigUsername:
			cfg.Username = value
		case ConfigMuninn:
			cfg.MuninnAddr = value
		case ConfigMuninnServers:
			if err := json.Unmarshal([]byte(value), &cfg.MuninnServers); err != nil {
				return nil, fmt.Errorf("parse muninn_servers: %w", err)
			}
		case ConfigPeerID:
			cfg.PeerID = value
		case ConfigChunkTTL:
			cfg.ChunkTTL = value
		case ConfigPeerFlag:
			cfg.PeerFlag = value
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read app configuration: %w", err)
	}
	if !found {
		return nil, ErrConfigNotFound
	}
	return cfg, nil
}

func (s *SQLiteStore) SaveAppConfig(cfg *config.Config) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = saveAppConfig(tx, cfg); err != nil {
		return err
	}
	return tx.Commit()
}

func saveAppConfig(tx *sql.Tx, cfg *config.Config) error {
	if cfg == nil {
		return errors.New("config is nil")
	}
	servers, err := json.Marshal(cfg.MuninnServers)
	if err != nil {
		return err
	}
	for _, kv := range [][2]string{
		{"rns_config", cfg.RNSConfig}, {ConfigUsername, cfg.Username}, {ConfigMuninn, cfg.MuninnAddr},
		{ConfigMuninnServers, string(servers)}, {ConfigPeerID, cfg.PeerID}, {ConfigChunkTTL, cfg.ChunkTTL}, {ConfigPeerFlag, cfg.PeerFlag},
	} {
		// Legacy partial profiles omit optional identity and delivery fields.
		if kv[1] == "" && kv[0] != "rns_config" && kv[0] != ConfigMuninn {
			continue
		}
		if _, err := tx.Exec(setConfigSQL, kv[0], kv[1]); err != nil {
			return fmt.Errorf("save %s: %w", kv[0], err)
		}
	}
	return nil
}

func (s *SQLiteStore) ImportLegacyFiles(dbDir string) error {
	if _, err := s.GetConfigValue(ConfigCryptoKeys); err != nil && !errors.Is(err, ErrConfigNotFound) {
		return err
	} else if errors.Is(err, ErrConfigNotFound) {
		keysPath := filepath.Join(dbDir, "keys.conf")
		if data, err := os.ReadFile(keysPath); err == nil {
			if err := s.SaveKeysJSON(string(data)); err != nil {
				return fmt.Errorf("import keys.conf: %w", err)
			}
		}
	}

	if _, err := s.LoadAppConfig(); err != nil && !errors.Is(err, ErrConfigNotFound) {
		return err
	} else if errors.Is(err, ErrConfigNotFound) {
		configPath := filepath.Join(dbDir, "config.conf")
		if data, err := os.ReadFile(configPath); err == nil {
			var cfg config.Config
			if err := json.Unmarshal(data, &cfg); err != nil {
				return fmt.Errorf("parse config.conf: %w", err)
			}
			if err := s.SaveAppConfig(&cfg); err != nil {
				return fmt.Errorf("import config.conf: %w", err)
			}
		}
	}
	return nil
}
