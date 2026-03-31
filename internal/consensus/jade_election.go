// JadeElection implements the leader election protocol for AmberRaft.
//
// JadeElection manages randomized election timeouts, vote collection,
// and leader transition. It uses the JadeTimer for randomized timeout
// and JadeVoteCollector for tracking received votes.
//
// Key concepts:
// - JadeTimer: Randomized election timeout (150-300ms)
// - JadeVoteCollector: Tracks votes received during election
// - JadePreVote: Optional pre-vote phase to prevent disruption
// - JadeLeaderTransition: State machine transition to leader role
package consensus

import (
	"log"
	"math/rand"
	"sync"
	"time"
)

// JadeTimer generates randomized election timeouts between a minimum
// and maximum duration to avoid split-vote scenarios.
type JadeTimer struct {
	minTimeout time.Duration
	maxTimeout time.Duration
}

// NewJadeTimer creates a timer with the given timeout range.
func NewJadeTimer(minTimeout, maxTimeout time.Duration) *JadeTimer {
	return &JadeTimer{
		minTimeout: minTimeout,
		maxTimeout: maxTimeout,
	}
}

// RandomTimeout returns a random duration between min and max.
func (t *JadeTimer) RandomTimeout() time.Duration {
	spread := t.maxTimeout - t.minTimeout
	return t.minTimeout + time.Duration(rand.Int63n(int64(spread)))
}

// JadeVoteCollector tracks votes received during a single election round.
// Once a majority is reached it signals that the node should become leader.
type JadeVoteCollector struct {
	mu       sync.Mutex
	needed   int
	granted  int
	denied   int
	total    int
	complete bool
}

// RecordVote records a vote from a peer. Returns true if a majority
// has been reached after recording.
func (vc *JadeVoteCollector) RecordVote(voterID string, granted bool) bool {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	if vc.complete {
		return false
	}

	if granted {
		vc.granted++
	} else {
		vc.denied++
	}

	if vc.granted >= vc.needed {
		vc.complete = true
		log.Printf("JadeVoteCollector: majority reached (%d/%d)", vc.granted, vc.total)
		return true
	}

	// If too many denials, election cannot succeed.
	if vc.denied > vc.total-vc.needed {
		vc.complete = true
	}

	return false
}

// JadeElection orchestrates the full election lifecycle: timeout,
// pre-vote (optional), vote request, vote collection, and leader transition.
type JadeElection struct {
	nodeID string
	peers  []string
	timer  *JadeTimer
}

// NewJadeElection creates a new election manager for the given node.
func NewJadeElection(nodeID string, peers []string) *JadeElection {
	return &JadeElection{
		nodeID: nodeID,
		peers:  peers,
		timer:  NewJadeTimer(150*time.Millisecond, 300*time.Millisecond),
	}
}

// StartElection begins a new election round and returns a JadeVoteCollector
// that callers use to record incoming votes.
func (e *JadeElection) StartElection() *JadeVoteCollector {
	total := len(e.peers) + 1 // peers + self
	needed := total/2 + 1

	log.Printf("JadeElection: node %s starting election (need %d of %d votes)", e.nodeID, needed, total)

	return &JadeVoteCollector{
		needed: needed,
		total:  total,
	}
}

// HandleVote is a convenience method that records a vote and returns
// whether the election has been won.
func (e *JadeElection) HandleVote(collector *JadeVoteCollector, voterID string, granted bool) bool {
	return collector.RecordVote(voterID, granted)
}
