package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/messenger"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
)

func cliOptions(cfg *config.Config) []messenger.MessengerOption {
	auto := cfg.AutoAcceptGroupInvites == nil || *cfg.AutoAcceptGroupInvites
	opts := []messenger.MessengerOption{messenger.WithPeerFlag(muninn.PeerFlag(cfg.PeerFlag)), messenger.WithAutoAcceptGroupInvites(auto)}
	if cfg.ChunkTTLSet {
		opts = append(opts, messenger.WithChunkTTL(cfg.ChunkTTL))
	} else {
		opts = append(opts, messenger.WithDefaultChunkTTL(cfg.ChunkTTL))
	}
	if cfg.MuninnServers != nil {
		opts = append(opts, messenger.WithMuninnServers(cfg.MuninnServers))
	}
	return append(opts, messenger.WithRNSConfig(cfg.RNSConfig))
}

func main() {
	cfg := config.Parse()
	if cfg == nil {
		os.Exit(1)
	}

	var mc *muninn.Client
	if cfg.MuninnAddr != "" {
		mc = muninn.NewClient(cfg.MuninnAddr)
	}
	m, err := messenger.New(cfg.Username, mc, cfg.DBPath, cliOptions(cfg)...)
	if err != nil {
		log.Fatalf("failed to create messenger: %v", err)
	}

	if err := m.EnsureRegistered(); err != nil {
		log.Printf("warning: register failed: %v", err)
	}

	log.Printf("started: username=%s muninn=%s db=%s", m.Username, m.Config().MuninnAddr, cfg.DBPath)

	if cfg.Stdio {
		defer m.Shutdown()
		if err := serveStdio(m, os.Stdin, os.Stdout); err != nil {
			log.Printf("stdio: %v", err)
		}
		return
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("shutting down...")
	m.Shutdown()
}
