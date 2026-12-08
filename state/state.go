package state

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

type Snapshot struct {
	Data      []byte            `json:"data"`
	Meta      map[string]string `json:"meta,omitempty"`
	CreatedAt time.Time         `json:"createdAt"`
}

type Store interface {
	Save(ctx context.Context, key string, snapshot Snapshot) error
	Load(ctx context.Context, key string) (Snapshot, bool, error)
	Delete(ctx context.Context, key string) error
	Keys(ctx context.Context) ([]string, error)
}

type MemoryStore struct {
	mu   sync.RWMutex
	data map[string]Snapshot
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{data: make(map[string]Snapshot)}
}

func (m *MemoryStore) Save(ctx context.Context, key string, snapshot Snapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key == "" {
		return errors.New("state key is required")
	}
	if snapshot.CreatedAt.IsZero() {
		snapshot.CreatedAt = time.Now()
	}
	m.mu.Lock()
	// Copy what the caller handed in. Data and Meta are references, so storing
	// them as they are lets a caller that reuses its buffer — or keeps editing
	// the map it passed — silently rewrite a state that was already saved.
	m.data[key] = cloneSnapshot(snapshot)
	m.mu.Unlock()
	return nil
}

func (m *MemoryStore) Load(ctx context.Context, key string) (Snapshot, bool, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, false, err
	}
	m.mu.RLock()
	snapshot, ok := m.data[key]
	if ok {
		// Hand out a copy for the same reason Save takes one: a caller that mutates
		// what it loaded must not be editing the stored state.
		snapshot = cloneSnapshot(snapshot)
	}
	m.mu.RUnlock()
	return snapshot, ok, nil
}

func (m *MemoryStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.data, key)
	m.mu.Unlock()
	return nil
}

// Keys returns the keys in sorted order, so a caller that diffs or checkpoints
// them gets the same sequence on every call instead of the map's random one.
func (m *MemoryStore) Keys(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	keys := make([]string, 0, len(m.data))
	for key := range m.data {
		keys = append(keys, key)
	}
	m.mu.RUnlock()
	sort.Strings(keys)
	return keys, nil
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	clone := snapshot
	if snapshot.Data != nil {
		clone.Data = make([]byte, len(snapshot.Data))
		copy(clone.Data, snapshot.Data)
	}
	if len(snapshot.Meta) > 0 {
		clone.Meta = make(map[string]string, len(snapshot.Meta))
		for key, value := range snapshot.Meta {
			clone.Meta[key] = value
		}
	}
	return clone
}
