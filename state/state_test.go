package state

import (
	"context"
	"slices"
	"sync"
	"testing"
)

// TestMemoryStoreSaveAndLoadCopy pins K-12: a caller that reuses its buffer or
// keeps editing the map it handed in must not be rewriting a state that was
// already saved, and a caller that mutates what it loaded must not be editing the
// store either.
func TestMemoryStoreSaveAndLoadCopy(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	data := []byte("checkpoint")
	meta := map[string]string{"operator": "window"}
	if err := store.Save(ctx, "k", Snapshot{Data: data, Meta: meta}); err != nil {
		t.Fatalf("save: %v", err)
	}
	data[0] = 'X'
	meta["operator"] = "hijacked"

	loaded, ok, err := store.Load(ctx, "k")
	if err != nil || !ok {
		t.Fatalf("load ok=%v err=%v, want the snapshot", ok, err)
	}
	if string(loaded.Data) != "checkpoint" {
		t.Fatalf("data = %q, want the bytes as they were saved", loaded.Data)
	}
	if loaded.Meta["operator"] != "window" {
		t.Fatalf("meta = %v, want the map as it was saved", loaded.Meta)
	}

	loaded.Data[0] = 'Y'
	loaded.Meta["operator"] = "hijacked"
	again, ok, err := store.Load(ctx, "k")
	if err != nil || !ok {
		t.Fatalf("second load ok=%v err=%v", ok, err)
	}
	if string(again.Data) != "checkpoint" || again.Meta["operator"] != "window" {
		t.Fatalf("second load = %q %v, want the stored state unchanged", again.Data, again.Meta)
	}
}

func TestMemoryStoreLoadReportsAMissingKey(t *testing.T) {
	store := NewMemoryStore()
	snapshot, ok, err := store.Load(context.Background(), "missing")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if ok {
		t.Fatalf("load ok=true, want false for a missing key (got %#v)", snapshot)
	}
}

func TestMemoryStoreSaveRejectsAnEmptyKey(t *testing.T) {
	store := NewMemoryStore()
	if err := store.Save(context.Background(), "", Snapshot{}); err == nil {
		t.Fatal("Save() = nil, want an error for an empty key")
	}
}

// TestMemoryStoreKeysAreSorted pins K-13: a caller that diffs or checkpoints the
// keys must not see the map's random iteration order.
func TestMemoryStoreKeysAreSorted(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	want := []string{"c", "a", "e", "b", "d"}
	for _, key := range want {
		if err := store.Save(ctx, key, Snapshot{Data: []byte(key)}); err != nil {
			t.Fatalf("save %s: %v", key, err)
		}
	}
	sorted := []string{"a", "b", "c", "d", "e"}
	for range 20 {
		keys, err := store.Keys(ctx)
		if err != nil {
			t.Fatalf("keys: %v", err)
		}
		if !slices.Equal(keys, sorted) {
			t.Fatalf("Keys() = %v, want %v", keys, sorted)
		}
	}
}

func TestMemoryStoreDeleteAndContext(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.Save(ctx, "k", Snapshot{Data: []byte("v")}); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok, err := store.Load(ctx, "k"); err != nil || ok {
		t.Fatalf("load after delete ok=%v err=%v, want false", ok, err)
	}
	// Deleting something that is not there is not an error.
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("second delete: %v", err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Save(cancelled, "k", Snapshot{}); err == nil {
		t.Fatal("Save() = nil, want the cancelled context")
	}
	if _, _, err := store.Load(cancelled, "k"); err == nil {
		t.Fatal("Load() = nil, want the cancelled context")
	}
	if err := store.Delete(cancelled, "k"); err == nil {
		t.Fatal("Delete() = nil, want the cancelled context")
	}
	if _, err := store.Keys(cancelled); err == nil {
		t.Fatal("Keys() = nil, want the cancelled context")
	}
}

func TestMemoryStoreIsSafeUnderConcurrentUse(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := string(rune('a' + i))
			for range 50 {
				if err := store.Save(ctx, key, Snapshot{Data: []byte(key), Meta: map[string]string{"n": key}}); err != nil {
					t.Errorf("save: %v", err)
					return
				}
				snapshot, _, err := store.Load(ctx, key)
				if err != nil {
					t.Errorf("load: %v", err)
					return
				}
				snapshot.Data[0] = 'X'
				snapshot.Meta["n"] = "X"
				if _, err := store.Keys(ctx); err != nil {
					t.Errorf("keys: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	for i := range 16 {
		key := string(rune('a' + i))
		snapshot, ok, err := store.Load(ctx, key)
		if err != nil || !ok {
			t.Fatalf("load %s ok=%v err=%v", key, ok, err)
		}
		if string(snapshot.Data) != key || snapshot.Meta["n"] != key {
			t.Fatalf("snapshot %s = %q %v, want the stored state unchanged", key, snapshot.Data, snapshot.Meta)
		}
	}
}
