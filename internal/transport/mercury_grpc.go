// Package transport implements the VortexDB network layer.
//
// MercuryGRPC handles inter-node communication using gRPC. It provides
// the MercuryServer for incoming connections and MercuryClient for
// outgoing RPCs. The MercuryRouter dispatches incoming requests to
// the appropriate handler (consensus, replication, client query).
//
// Key concepts:
// - MercuryServer: gRPC server accepting peer and client connections
// - MercuryClient: gRPC client pool for outgoing peer communication
// - MercuryRouter: Request dispatcher based on message type
// - MercuryPeerRegistry: Tracks known cluster nodes
package transport

import (
	"fmt"
	"log"
	"net"
	"sync"

	"google.golang.org/grpc"
)

// MercuryPeerRegistry tracks all known nodes in the VortexDB cluster.
// It is updated when nodes join or leave and is used by MercuryClient
// to maintain connections.
type MercuryPeerRegistry struct {
	mu    sync.RWMutex
	peers map[string]string // peerID -> address
}

// MercuryRouter dispatches incoming gRPC requests to the appropriate
// handler based on the message type (consensus, replication, query).
type MercuryRouter struct {
	handlers map[string]func(msg []byte) ([]byte, error)
}

// MercuryClient manages outgoing gRPC connections to peer nodes.
// It maintains a pool of persistent connections for efficiency.
type MercuryClient struct {
	mu    sync.RWMutex
	conns map[string]*grpc.ClientConn
}

// MercuryServer is the gRPC server that accepts peer and client
// connections. It embeds a MercuryRouter for request dispatch and
// a MercuryPeerRegistry for cluster membership tracking.
type MercuryServer struct {
	addr     string
	listener net.Listener
	server   *grpc.Server
	registry *MercuryPeerRegistry
	router   *MercuryRouter
	client   *MercuryClient
}

// NewMercuryGRPC creates a new gRPC server bound to addr with the
// given initial peer list.
func NewMercuryGRPC(addr string, peers []string) *MercuryServer {
	registry := &MercuryPeerRegistry{
		peers: make(map[string]string),
	}
	for i, p := range peers {
		registry.peers[fmt.Sprintf("node-%d", i)] = p
	}

	return &MercuryServer{
		addr:     addr,
		server:   grpc.NewServer(),
		registry: registry,
		router:   &MercuryRouter{handlers: make(map[string]func(msg []byte) ([]byte, error))},
		client:   &MercuryClient{conns: make(map[string]*grpc.ClientConn)},
	}
}

// Start begins listening for incoming gRPC connections. This method
// blocks until the server is stopped.
func (s *MercuryServer) Start() error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("mercury: failed to listen on %s: %w", s.addr, err)
	}
	s.listener = lis
	log.Printf("MercuryGRPC listening on %s", s.addr)
	return s.server.Serve(lis)
}

// SendToPeer sends a message to a specific peer node identified by
// peerID. It looks up the address in the MercuryPeerRegistry and
// uses MercuryClient to deliver the message.
func (s *MercuryServer) SendToPeer(peerID string, msg []byte) error {
	s.registry.mu.RLock()
	addr, ok := s.registry.peers[peerID]
	s.registry.mu.RUnlock()

	if !ok {
		return fmt.Errorf("mercury: unknown peer %s", peerID)
	}

	_ = addr // placeholder: dial and send via gRPC client
	_ = msg
	return nil
}

// Broadcast sends a message to all known peers in the cluster.
// It iterates over the MercuryPeerRegistry and calls SendToPeer
// for each node, collecting any errors.
func (s *MercuryServer) Broadcast(msg []byte) error {
	s.registry.mu.RLock()
	peers := make([]string, 0, len(s.registry.peers))
	for id := range s.registry.peers {
		peers = append(peers, id)
	}
	s.registry.mu.RUnlock()

	var firstErr error
	for _, peerID := range peers {
		if err := s.SendToPeer(peerID, msg); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
