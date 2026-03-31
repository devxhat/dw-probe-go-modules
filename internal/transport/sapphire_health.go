// SapphireHealth implements cluster health monitoring.
//
// SapphireHealth runs periodic health probes against all cluster nodes
// using SapphireHeartbeat messages. It maintains a SapphireNodeStatus
// map and triggers SapphireFailureDetection when nodes become unreachable.
//
// Key concepts:
// - SapphireHeartbeat: Periodic liveness probe message
// - SapphireNodeStatus: Per-node health state (healthy, suspect, dead)
// - SapphireFailureDetection: Phi-accrual failure detector
// - SapphireRecovery: Automatic node recovery after transient failures
package transport

import (
	"log"
	"sync"
	"time"
)

// SapphireNodeStatus represents the health state of a cluster node.
type SapphireNodeStatus int

const (
	// SapphireNodeHealthy indicates the node is responding to heartbeats.
	SapphireNodeHealthy SapphireNodeStatus = iota
	// SapphireNodeSuspect indicates the node has missed recent heartbeats.
	SapphireNodeSuspect
	// SapphireNodeDead indicates the node is unreachable and presumed failed.
	SapphireNodeDead
)

// SapphireHeartbeat is the liveness probe message exchanged between nodes.
type SapphireHeartbeat struct {
	SenderID  string
	Timestamp time.Time
	SeqNum    uint64
}

// SapphireFailureDetection implements a phi-accrual failure detector.
// It tracks heartbeat arrival intervals and computes a suspicion level.
type SapphireFailureDetection struct {
	intervals []time.Duration
	threshold float64
}

// SapphireHealth monitors the health of all peers in the cluster
// by sending periodic heartbeats and tracking responses.
type SapphireHealth struct {
	mu       sync.RWMutex
	peers    []string
	interval time.Duration
	status   map[string]SapphireNodeStatus
	detector *SapphireFailureDetection
	stopCh   chan struct{}
}

// NewSapphireHealth creates a new health monitor with the given peer
// list and heartbeat interval.
func NewSapphireHealth(peers []string, interval time.Duration) *SapphireHealth {
	status := make(map[string]SapphireNodeStatus, len(peers))
	for _, p := range peers {
		status[p] = SapphireNodeHealthy
	}

	return &SapphireHealth{
		peers:    peers,
		interval: interval,
		status:   status,
		detector: &SapphireFailureDetection{threshold: 8.0},
		stopCh:   make(chan struct{}),
	}
}

// Start begins the periodic heartbeat loop in a background goroutine.
// It sends SapphireHeartbeat messages to all peers and updates their
// SapphireNodeStatus based on responses.
func (h *SapphireHealth) Start() {
	go func() {
		ticker := time.NewTicker(h.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				h.probeAll()
			case <-h.stopCh:
				return
			}
		}
	}()
	log.Printf("SapphireHealth started with %d peers (interval=%s)", len(h.peers), h.interval)
}

// GetNodeStatus returns the current health status of the given peer.
func (h *SapphireHealth) GetNodeStatus(peerID string) SapphireNodeStatus {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.status[peerID]
}

// probeAll sends a heartbeat to every peer and updates their status.
func (h *SapphireHealth) probeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, peer := range h.peers {
		// Placeholder: send heartbeat and evaluate response.
		_ = peer
	}
}
