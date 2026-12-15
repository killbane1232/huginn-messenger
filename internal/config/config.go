package config

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
)

type Config struct {
	AutoAcceptGroupInvites *bool `json:"auto_accept_group_invites,omitempty"`

	Stdio         bool     `json:"-"`
	RNSConfig     string   `json:"rns_config,omitempty"`
	MuninnServers []string `json:"muninn_servers,omitempty"`
	MuninnAddr    string   `json:"muninn"`
	Username      string   `json:"username"`
	PeerID        string   `json:"peer_id,omitempty"`
	DBPath        string   `json:"-"`
	ChunkTTL      string   `json:"chunk_ttl"`
	ChunkTTLSet   bool     `json:"-"` // The CLI flag was supplied, even if its value is 1w.
	PeerFlag      string   `json:"peer_flag"`
}

const (
	configPath      = "config.conf"
	DefaultChunkTTL = "1w"
)

// File settings can predate the change of transport. Never pass an old
// HTTP endpoint to the core as an explicit override of saved RNS settings.
func (c *Config) discardLegacyAddresses() {
	legacy := func(raw string) bool {
		s := strings.ToLower(strings.TrimSpace(raw))
		return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")
	}
	if legacy(c.MuninnAddr) {
		c.MuninnAddr = ""
	}
	var servers []string
	for _, s := range c.MuninnServers {
		if !legacy(s) {
			servers = append(servers, s)
		}
	}
	c.MuninnServers = servers
}

func Parse() *Config {
	c := &Config{
		DBPath:   "huginn.db",
		ChunkTTL: DefaultChunkTTL,
	}

	if data, err := os.ReadFile(configPath); err == nil {
		if err := json.Unmarshal(data, c); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to parse %s: %v\n", configPath, err)
		}
	}
	c.discardLegacyAddresses()
	if addr := strings.TrimSpace(os.Getenv("MUNINN_ADDR")); addr != "" {
		c.MuninnAddr = addr
	}

	flag.StringVar(&c.MuninnAddr, "muninn", c.MuninnAddr, "Muninn RNS destination (rns://<32 hex digits>)")
	flag.StringVar(&c.Username, "username", c.Username, "your username (required)")
	flag.StringVar(&c.DBPath, "db", c.DBPath, "path to SQLite database")
	flag.Func("chunk-ttl", "override saved chunk TTL (1d, 1w, 1m)", func(value string) error {
		if !ValidChunkTTL(value) {
			return fmt.Errorf("expected 1d, 1w or 1m")
		}
		c.ChunkTTL, c.ChunkTTLSet = strings.ToLower(value), true
		return nil
	})
	flag.StringVar(&c.PeerFlag, "peer-flag", c.PeerFlag, "peer flag: thin (default), thick, very_thick")
	known := strings.Join(c.MuninnServers, ",")
	if v, ok := os.LookupEnv("MUNINN_SERVERS"); ok {
		known = v
	}
	flag.StringVar(&known, "muninn-servers", known, "comma-separated additional rns:// Muninn destinations")
	flag.Func("rns-config", "path to an existing native RNS config file", func(value string) error {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("expected a non-empty path")
		}
		c.RNSConfig = value
		return nil
	})
	// The CLI historically runs headless, including the RNS laboratory.
	if c.AutoAcceptGroupInvites == nil {
		c.AutoAcceptGroupInvites = new(bool)
		*c.AutoAcceptGroupInvites = true
	}
	flag.BoolVar(c.AutoAcceptGroupInvites, "auto-accept-group-invites", *c.AutoAcceptGroupInvites, "join incoming groups automatically")
	flag.BoolVar(&c.Stdio, "stdio", false, "serve local JSON commands on stdin/stdout")
	flag.Parse()
	c.MuninnServers = nil
	for _, address := range strings.Split(known, ",") {
		if address = strings.TrimSpace(address); address != "" {
			c.MuninnServers = append(c.MuninnServers, address)
		}
	}

	if c.Username == "" {
		c.Username = uuid.New().String()
	}
	return c
}

var chunkTTLs = map[string]int{"1d": 86400, "1w": 604800, "1m": 2592000}

func ValidChunkTTL(ttl string) bool {
	return chunkTTLs[strings.ToLower(ttl)] > 0
}

func ChunkTTLSeconds(ttl string) int {
	if seconds := chunkTTLs[strings.ToLower(ttl)]; seconds > 0 {
		return seconds
	}
	return chunkTTLs[DefaultChunkTTL]
}

func (c *Config) Save() error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(configPath, data, 0644)
}
