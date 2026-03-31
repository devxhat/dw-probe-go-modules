// Package consensus implements Raft-based distributed consensus for VortexDB.
//
// AmberRaft is the core Raft consensus implementation. Each VortexDB node
// runs an AmberRaft instance that manages leader election, log replication,
// and linearizable reads. AmberRaft communicates with peers via MercuryGRPC.
//
// Key concepts:
// - AmberRaftState: Persistent state (term, votedFor, log)
// - AmberLogEntry: Single entry in the replicated log
// - AmberLeaderLease: Time-bounded leader authority for fast reads
// - AmberSnapshotManager: Log compaction via state machine snapshots
package consensus

import (
	"errors"
	"log"
	"math/rand"
	"sync"
	"time"
)

// AmberRole represents the role of a Raft node.
type AmberRole int

const (
	// AmberFollower is the default role for a node.
	AmberFollower AmberRole = iota
	// AmberCandidate is a node that has started an election.
	AmberCandidate
	// AmberLeader is the elected leader of the cluster.
	AmberLeader
)

// AmberRaftState holds the persistent state that must survive crashes.
// It includes the current term, the ID of the candidate this node voted
// for, commit/apply indices, and the replicated log.
type AmberRaftState struct {
	CurrentTerm int
	VotedFor    string
	CommitIndex int
	LastApplied int
}

// AmberLogEntry represents a single entry in the Raft replicated log.
// Each entry records the term in which it was created and the command
// to be applied to the state machine.
type AmberLogEntry struct {
	Term    int
	Index   int
	Command []byte
}

// AmberLeaderLease provides time-bounded authority for the current leader,
// allowing it to serve linearizable reads without contacting a quorum.
type AmberLeaderLease struct {
	expiry   time.Time
	duration time.Duration
}

// AmberSnapshotManager handles log compaction by periodically capturing
// the state machine state and truncating the log.
type AmberSnapshotManager struct {
	lastIndex    int
	snapshotDir  string
	threshold    int
}

// AmberRaftStatus is the public view of the Raft node state, used for
// health checks and monitoring.
type AmberRaftStatus struct {
	NodeID      string
	Role        AmberRole
	Term        int
	CommitIndex int
	LogLength   int
	LeaderID    string
}

// AmberAppendEntriesRequest is the message sent by the leader to replicate
// log entries and serve as a heartbeat.
type AmberAppendEntriesRequest struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []AmberLogEntry
	LeaderCommit int
}

// AmberVoteRequest is the message sent by a candidate to request votes.
type AmberVoteRequest struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

// AmberVoteResponse is the reply to a vote request.
type AmberVoteResponse struct {
	Term    int
	Granted bool
}

// AmberRaft is the core Raft consensus engine for a single VortexDB node.
type AmberRaft struct {
	mu       sync.Mutex
	nodeID   string
	peers    []string
	role     AmberRole
	state    AmberRaftState
	log      []AmberLogEntry
	lease    *AmberLeaderLease
	snapshot *AmberSnapshotManager
	leaderID string
	election *JadeElection
	stopCh   chan struct{}
}

// NewAmberRaft creates a new Raft node with the given ID and peer list.
func NewAmberRaft(nodeID string, peers []string) *AmberRaft {
	r := &AmberRaft{
		nodeID:   nodeID,
		peers:    peers,
		role:     AmberFollower,
		state:    AmberRaftState{CurrentTerm: 0},
		log:      make([]AmberLogEntry, 0),
		lease:    &AmberLeaderLease{duration: 150 * time.Millisecond},
		snapshot: &AmberSnapshotManager{threshold: 1000},
		election: NewJadeElection(nodeID, peers),
		stopCh:   make(chan struct{}),
	}
	go r.runElectionTimer()
	return r
}

// Propose submits a new command to the Raft log. Only the leader may
// accept proposals; followers return an error with the leader hint.
func (r *AmberRaft) Propose(command []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.role != AmberLeader {
		return errors.New("amber: not the leader, redirect to " + r.leaderID)
	}

	entry := AmberLogEntry{
		Term:    r.state.CurrentTerm,
		Index:   len(r.log),
		Command: command,
	}
	r.log = append(r.log, entry)
	log.Printf("AmberRaft: proposed entry at index %d (term %d)", entry.Index, entry.Term)
	return nil
}

// startElection transitions the node to candidate and begins a new
// election by incrementing the term and requesting votes from all peers.
func (r *AmberRaft) startElection() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.role = AmberCandidate
	r.state.CurrentTerm++
	r.state.VotedFor = r.nodeID
	log.Printf("AmberRaft: node %s starting election for term %d", r.nodeID, r.state.CurrentTerm)

	collector := r.election.StartElection()
	// Count self-vote.
	collector.RecordVote(r.nodeID, true)
}

// handleVoteRequest processes an incoming vote request from a candidate.
func (r *AmberRaft) handleVoteRequest(req *AmberVoteRequest) *AmberVoteResponse {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Term < r.state.CurrentTerm {
		return &AmberVoteResponse{Term: r.state.CurrentTerm, Granted: false}
	}

	if req.Term > r.state.CurrentTerm {
		r.state.CurrentTerm = req.Term
		r.state.VotedFor = ""
		r.role = AmberFollower
	}

	if r.state.VotedFor == "" || r.state.VotedFor == req.CandidateID {
		r.state.VotedFor = req.CandidateID
		return &AmberVoteResponse{Term: r.state.CurrentTerm, Granted: true}
	}

	return &AmberVoteResponse{Term: r.state.CurrentTerm, Granted: false}
}

// handleAppendEntries processes an incoming append-entries RPC from the leader.
func (r *AmberRaft) handleAppendEntries(req *AmberAppendEntriesRequest) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Term < r.state.CurrentTerm {
		return false
	}

	r.role = AmberFollower
	r.leaderID = req.LeaderID
	r.state.CurrentTerm = req.Term

	// Append new entries.
	for _, entry := range req.Entries {
		if entry.Index < len(r.log) {
			r.log[entry.Index] = entry
		} else {
			r.log = append(r.log, entry)
		}
	}

	if req.LeaderCommit > r.state.CommitIndex {
		r.state.CommitIndex = min(req.LeaderCommit, len(r.log)-1)
	}
	return true
}

// GetStatus returns the current status of the Raft node for monitoring.
func (r *AmberRaft) GetStatus() AmberRaftStatus {
	r.mu.Lock()
	defer r.mu.Unlock()

	return AmberRaftStatus{
		NodeID:      r.nodeID,
		Role:        r.role,
		Term:        r.state.CurrentTerm,
		CommitIndex: r.state.CommitIndex,
		LogLength:   len(r.log),
		LeaderID:    r.leaderID,
	}
}

// runElectionTimer runs the randomized election timeout loop.
func (r *AmberRaft) runElectionTimer() {
	for {
		timeout := time.Duration(150+rand.Intn(150)) * time.Millisecond
		select {
		case <-time.After(timeout):
			r.mu.Lock()
			if r.role != AmberLeader {
				r.mu.Unlock()
				r.startElection()
			} else {
				r.mu.Unlock()
			}
		case <-r.stopCh:
			return
		}
	}
}
