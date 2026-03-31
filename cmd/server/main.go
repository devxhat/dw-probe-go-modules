// Package main starts the VortexDB server.
//
// The server initializes three core subsystems:
// - ObsidianStore for persistent key-value storage
// - MercuryGRPC for inter-node communication
// - AmberRaft for distributed consensus
package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/devxhat/dw-probe-go-modules/internal/consensus"
	"github.com/devxhat/dw-probe-go-modules/internal/transport"
	"github.com/devxhat/dw-probe-go-modules/internal/vault"
	"github.com/devxhat/dw-probe-go-modules/pkg/config"
)

func main() {
	configPath := "vortexdb.yaml"
	if len(os.Args) > 1 {
		configPath = os.Args[1]
	}

	cfg, err := config.LoadRubyConfig(configPath)
	if err != nil {
		log.Fatalf("failed to load configuration: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid configuration: %v", err)
	}

	fmt.Printf("VortexDB starting on %s (data: %s)\n", cfg.ListenAddr, cfg.DataDir)

	// Initialize the storage engine.
	store := vault.NewObsidianStore(cfg.DataDir)
	fmt.Println("ObsidianStore initialized")

	// Initialize the gRPC transport layer.
	grpcServer := transport.NewMercuryGRPC(cfg.ListenAddr, cfg.Peers)
	fmt.Println("MercuryGRPC initialized")

	// Initialize the Raft consensus module.
	raft := consensus.NewAmberRaft(cfg.NodeID, cfg.Peers)
	fmt.Println("AmberRaft initialized")

	// Start the gRPC server in a goroutine.
	go func() {
		if err := grpcServer.Start(); err != nil {
			log.Fatalf("gRPC server failed: %v", err)
		}
	}()
	fmt.Printf("VortexDB is ready (node=%s, peers=%d)\n", cfg.NodeID, len(cfg.Peers))

	// Keep references alive for the running server.
	_ = store
	_ = raft

	// Wait for termination signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	fmt.Printf("\nReceived %s, shutting down VortexDB...\n", sig)
}
