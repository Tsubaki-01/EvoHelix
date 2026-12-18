package proxy

import (
	"container/list"
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

const defaultManifestCapacity = 32

type manifestCache struct {
	shards   [4]manifestShard
	capacity int
	clock    atomic.Uint64
	loads    singleflight.Group
}

type manifestShard struct {
	mu   sync.Mutex
	sets map[string]*list.Element
	lru  list.List
}

type cachedManifest struct {
	set       string
	index     manifest
	touched   uint64
	entries   sealedValues[*indexedCase]
	responses sealedValues[Response]
}

func (c *manifestCache) shard(set string) *manifestShard {
	var h uint32 = 2166136261
	for i := 0; i < len(set); i++ {
		h ^= uint32(set[i])
		h *= 16777619
	}
	return &c.shards[h%uint32(len(c.shards))]
}

func (c *manifestCache) get(set string) *cachedManifest {
	shard := c.shard(set)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	e := shard.sets[set]
	if e == nil {
		return nil
	}
	shard.lru.MoveToFront(e)
	m := e.Value.(*cachedManifest)
	m.touched = c.clock.Add(1)
	return m
}

// Only insertions lock all shards. Comparing their tails lets hot shards use
// any available capacity while preserving global least-recently-used eviction.
func (c *manifestCache) insert(m *cachedManifest) {
	var oldest *cachedManifest
	size := 0
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		defer s.mu.Unlock()
		size += len(s.sets)
		if tail := s.lru.Back(); tail != nil {
			candidate := tail.Value.(*cachedManifest)
			if oldest == nil || candidate.touched < oldest.touched {
				oldest = candidate
			}
		}
	}
	if size >= c.capacity && oldest != nil {
		s := c.shard(oldest.set)
		s.lru.Remove(s.sets[oldest.set])
		delete(s.sets, oldest.set)
	}
	s := c.shard(m.set)
	if s.sets == nil {
		s.sets = make(map[string]*list.Element)
	}
	m.touched = c.clock.Add(1)
	s.sets[m.set] = s.lru.PushFront(m)
}

func (s *Service) loadManifest(ctx context.Context, set string) (*cachedManifest, error) {
	if m := s.manifests.get(set); m != nil {
		return m, nil
	}
	v, err, _ := s.manifests.loads.Do(set, func() (any, error) {
		if m := s.manifests.get(set); m != nil {
			return m, nil
		}
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		raw, err := s.readCached(loadCtx, setRoot(set)+"index")
		if err != nil {
			return nil, err
		}
		m := &cachedManifest{set: set}
		if err := json.Unmarshal(raw, &m.index); err != nil {
			return nil, err
		}
		s.manifests.insert(m)
		return m, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*cachedManifest), nil
}

// A sealed set owns its decoded cases and responses. Coalesce cold reads of
// the same object without serializing unrelated storage requests.
type sealedValues[T any] struct {
	items sync.Map
	loads singleflight.Group
}

func (c *sealedValues[T]) get(ctx context.Context, key string, load func(context.Context, string) (T, error)) (T, error) {
	if v, ok := c.items.Load(key); ok {
		return v.(T), nil
	}
	v, err, _ := c.loads.Do(key, func() (any, error) {
		if cached, ok := c.items.Load(key); ok {
			return cached, nil
		}
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		value, err := load(loadCtx, key)
		if err == nil {
			c.items.Store(key, value)
		}
		return value, err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return v.(T), nil
}

type exactKey struct {
	tool, exactFP string
	occ           int
}

type bizKey struct{ tool, semanticFP string }

type bizGroup struct {
	ambiguous    bool
	firstExactFP string
	byOcc        map[int]string
}

type indexedCase struct {
	exact  map[exactKey]string
	biz    map[bizKey]*bizGroup
	byTool map[string][]recordedEntry
}

func (s *Service) loadIndexedCase(ctx context.Context, key string) (*indexedCase, error) {
	rows, err := s.loadCaseEntries(ctx, key)
	if err != nil {
		return nil, err
	}
	idx := &indexedCase{
		exact:  make(map[exactKey]string, len(rows)),
		biz:    make(map[bizKey]*bizGroup),
		byTool: make(map[string][]recordedEntry),
	}
	for _, e := range rows {
		idx.exact[exactKey{e.Tool, e.Exact, e.Occurrence}] = e.Object
		idx.byTool[e.Tool] = append(idx.byTool[e.Tool], e)
		if e.Semantic == "" {
			continue
		}
		k := bizKey{e.Tool, e.Semantic}
		group := idx.biz[k]
		if group == nil {
			group = &bizGroup{firstExactFP: e.Exact, byOcc: make(map[int]string)}
			idx.biz[k] = group
		}
		if e.Exact != group.firstExactFP {
			group.ambiguous = true
		}
		group.byOcc[e.Occurrence] = e.Object
	}
	return idx, nil
}
