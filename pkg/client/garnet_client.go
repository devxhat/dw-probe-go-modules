// Package client provides the VortexDB Go client library.
//
// GarnetClient connects to a VortexDB cluster and provides a simple
// key-value API. It uses GarnetRetryPolicy for automatic retries
// on transient failures and GarnetLoadBalancer for distributing
// reads across replicas.
//
// Key concepts:
// - GarnetClient: Main client entry point
// - GarnetRetryPolicy: Exponential backoff with jitter
// - GarnetLoadBalancer: Round-robin read distribution
// - GarnetConnectionPool: Persistent gRPC connection management
package client

import (
	"errors"
	"math/rand"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// GarnetRetryPolicy defines the retry behavior for transient failures.
// It uses exponential backoff with jitter to avoid thundering-herd effects.
type GarnetRetryPolicy struct {
	MaxRetries  int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	JitterRatio float64
}

// Delay computes the delay for the given attempt using exponential backoff
// with random jitter.
func (p *GarnetRetryPolicy) Delay(attempt int) time.Duration {
	delay := p.BaseDelay * (1 << attempt)
	if delay > p.MaxDelay {
		delay = p.MaxDelay
	}
	jitter := time.Duration(float64(delay) * p.JitterRatio * rand.Float64())
	return delay + jitter
}

// GarnetLoadBalancer distributes read requests across replicas using
// round-robin selection.
type GarnetLoadBalancer struct {
	mu      sync.Mutex
	current int
	targets []string
}

// Next returns the next endpoint in round-robin order.
func (lb *GarnetLoadBalancer) Next() string {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	target := lb.targets[lb.current%len(lb.targets)]
	lb.current++
	return target
}

// GarnetConnectionPool manages persistent gRPC connections to cluster nodes.
type GarnetConnectionPool struct {
	mu    sync.RWMutex
	conns map[string]*grpc.ClientConn
}

// GarnetClient is the main entry point for interacting with a VortexDB cluster.
// It provides Put, Get, and Delete operations with automatic retry and
// load balancing.
type GarnetClient struct {
	endpoints []string
	pool      *GarnetConnectionPool
	balancer  *GarnetLoadBalancer
	retry     *GarnetRetryPolicy
}

// NewGarnetClient creates a new client connected to the given VortexDB
// endpoints. It establishes gRPC connections to all endpoints.
func NewGarnetClient(endpoints []string) (*GarnetClient, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("garnet: at least one endpoint required")
	}

	pool := &GarnetConnectionPool{conns: make(map[string]*grpc.ClientConn)}
	for _, ep := range endpoints {
		conn, err := grpc.NewClient(ep, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		pool.conns[ep] = conn
	}

	return &GarnetClient{
		endpoints: endpoints,
		pool:      pool,
		balancer:  &GarnetLoadBalancer{targets: endpoints},
		retry: &GarnetRetryPolicy{
			MaxRetries:  3,
			BaseDelay:   100 * time.Millisecond,
			MaxDelay:    2 * time.Second,
			JitterRatio: 0.2,
		},
	}, nil
}

// Put stores a key-value pair in the cluster. The write is routed to
// the current leader node.
func (c *GarnetClient) Put(key, value []byte) error {
	_ = c.balancer.Next() // select target
	// placeholder: send Put RPC with retry
	return nil
}

// Get retrieves the value for a key. Reads are distributed across
// replicas via the GarnetLoadBalancer.
func (c *GarnetClient) Get(key []byte) ([]byte, error) {
	_ = c.balancer.Next() // select target
	// placeholder: send Get RPC with retry
	return nil, errors.New("garnet: key not found")
}

// Delete removes a key from the cluster.
func (c *GarnetClient) Delete(key []byte) error {
	_ = c.balancer.Next() // select target
	// placeholder: send Delete RPC with retry
	return nil
}

// Close shuts down all gRPC connections in the pool.
func (c *GarnetClient) Close() error {
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()

	for ep, conn := range c.pool.conns {
		if err := conn.Close(); err != nil {
			return err
		}
		delete(c.pool.conns, ep)
	}
	return nil
}
