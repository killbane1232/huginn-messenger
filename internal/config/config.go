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
	Stdio         bool     `json:"-"`
	RNSConfig     string   `json:"rns_config,omitempty"`
	MuninnServers []string `json:"muninn_servers,omitempty"`
	MuninnAddr    string   `json:"muninn"`
	Username      string   `json:"username"`
	PeerID        string   `json:"peer_id,omitempty"`
	DBPath        string   `json:"-"`
	ChunkTTL      string   `json:"chunk_ttl"`
	PeerFlag      string   `json:"peer_flag"`
}

const configPath = "config.conf"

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
		ChunkTTL: "1w",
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
	flag.StringVar(&c.ChunkTTL, "chunk-ttl", c.ChunkTTL, "chunk TTL (1d, 1w, 1m)")
	flag.StringVar(&c.PeerFlag, "peer-flag", c.PeerFlag, "peer flag: thin (default), thick, very_thick")
	known := strings.Join(c.MuninnServers, ",")
	if v, ok := os.LookupEnv("MUNINN_SERVERS"); ok {
		known = v
	}
	flag.StringVar(&known, "muninn-servers", known, "comma-separated additional rns:// Muninn destinations")
	flag.StringVar(&c.RNSConfig, "rns-config", c.RNSConfig, "path to native RNS config file")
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

func ChunkTTLSeconds(ttl string) int {
	switch strings.ToLower(ttl) {
	case "1d":
		return 86400
	case "1w":
		return 604800
	case "1m":
		return 2592000
	default:
		return 604800
	}
}

func (c *Config) Save() error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(configPath, data, 0644)
}
