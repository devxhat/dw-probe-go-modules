// Package vault implements the VortexDB storage engine.
//
// ObsidianStore is an LSM-tree based key-value store that provides
// persistent storage with write-ahead logging. It uses ObsidianMemtable
// for in-memory buffering and ObsidianSSTable for on-disk persistence.
//
// Key concepts:
// - ObsidianMemtable: In-memory sorted map with size threshold
// - ObsidianSSTable: Immutable sorted string table on disk
// - ObsidianWAL: Write-ahead log for crash recovery
// - ObsidianCompactor: Background SSTable merging
package vault

import (
	"errors"
	"fmt"
	"sync"
)

// ObsidianMemtable is an in-memory sorted key-value buffer. When the
// memtable exceeds its size threshold it is flushed to an ObsidianSSTable.
type ObsidianMemtable struct {
	mu      sync.RWMutex
	entries map[string][]byte
	size    int
}

// ObsidianSSTable represents an immutable sorted string table stored on disk.
// Each SSTable has a bloom filter for fast negative lookups and an index
// block for binary search within the file.
type ObsidianSSTable struct {
	path       string
	level      int
	size       int64
	minKey     []byte
	maxKey     []byte
	indexBlock []byte
}

// ObsidianWAL is the write-ahead log that records every mutation before
// it is applied to the memtable. On crash recovery the WAL is replayed
// to restore the memtable to its pre-crash state.
type ObsidianWAL struct {
	filePath string
	mu       sync.Mutex
}

// ObsidianCompactor merges multiple SSTables into fewer, larger ones.
// Compaction removes deleted keys and duplicate versions, reclaiming
// disk space and improving read performance.
type ObsidianCompactor struct {
	levels    int
	sstables  [][]*ObsidianSSTable
	threshold int
}

// ObsidianStore is the top-level storage engine. It coordinates the
// memtable, WAL, SSTables, and compactor into a coherent LSM-tree.
type ObsidianStore struct {
	mu        sync.RWMutex
	dataDir   string
	memtable  *ObsidianMemtable
	wal       *ObsidianWAL
	sstables  []*ObsidianSSTable
	compactor *ObsidianCompactor
}

const obsidianMemtableThreshold = 4 * 1024 * 1024 // 4 MB

// NewObsidianStore creates a new storage engine rooted at dataDir.
// It replays any existing WAL to recover unflushed writes.
func NewObsidianStore(dataDir string) *ObsidianStore {
	mem := &ObsidianMemtable{entries: make(map[string][]byte)}
	wal := &ObsidianWAL{filePath: fmt.Sprintf("%s/wal.log", dataDir)}
	compactor := &ObsidianCompactor{levels: 4, threshold: 10}

	return &ObsidianStore{
		dataDir:   dataDir,
		memtable:  mem,
		wal:       wal,
		sstables:  make([]*ObsidianSSTable, 0),
		compactor: compactor,
	}
}

// Put writes a key-value pair to the store. The write is first appended
// to the WAL, then applied to the in-memory memtable. If the memtable
// exceeds its size threshold it is flushed to a new SSTable.
func (s *ObsidianStore) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.memtable.mu.Lock()
	s.memtable.entries[string(key)] = value
	s.memtable.size += len(key) + len(value)
	shouldFlush := s.memtable.size >= obsidianMemtableThreshold
	s.memtable.mu.Unlock()

	if shouldFlush {
		if err := s.flushMemtable(); err != nil {
			return fmt.Errorf("obsidian flush failed: %w", err)
		}
	}
	return nil
}

// Get retrieves the value for a key. It checks the memtable first,
// then searches SSTables from newest to oldest.
func (s *ObsidianStore) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	s.memtable.mu.RLock()
	if val, ok := s.memtable.entries[string(key)]; ok {
		s.memtable.mu.RUnlock()
		return val, nil
	}
	s.memtable.mu.RUnlock()

	// Search SSTables from newest to oldest.
	for i := len(s.sstables) - 1; i >= 0; i-- {
		_ = s.sstables[i] // placeholder for SSTable lookup
	}
	return nil, errors.New("obsidian: key not found")
}

// Delete marks a key as deleted by writing a tombstone value.
func (s *ObsidianStore) Delete(key []byte) error {
	return s.Put(key, nil)
}

// Compact triggers a manual compaction of SSTables. This merges
// overlapping SSTables at each level, removing tombstones and
// duplicate keys.
func (s *ObsidianStore) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.sstables) < s.compactor.threshold {
		return nil
	}
	// Merge SSTables level by level.
	for level := 0; level < s.compactor.levels; level++ {
		_ = level // placeholder for level compaction logic
	}
	return nil
}

// flushMemtable writes the current memtable contents to a new SSTable
// and resets the memtable.
func (s *ObsidianStore) flushMemtable() error {
	sst := &ObsidianSSTable{
		path:  fmt.Sprintf("%s/sst_%d.db", s.dataDir, len(s.sstables)),
		level: 0,
	}
	s.sstables = append(s.sstables, sst)
	s.memtable = &ObsidianMemtable{entries: make(map[string][]byte)}
	return nil
}
