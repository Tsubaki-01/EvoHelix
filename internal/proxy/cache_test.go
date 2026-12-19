package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

type countingObjectStore struct {
	ObjectStore
	mu   sync.Mutex
	gets map[string]int
}

func (s *countingObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.gets[key]++
	s.mu.Unlock()
	return s.ObjectStore.Get(ctx, key)
}

func TestResealSkipsIndexCreation(t *testing.T) {
	svc, in := replayFixture(t)
	objects := svc.objects.(memoryObjects)
	before := len(objects)
	if err := svc.Seal(context.Background(), in.Set); !errors.Is(err, storage.ErrExists) || len(objects) != before {
		t.Fatalf("second seal: %v objects %d -> %d", err, before, len(objects))
	}
}

func TestZeroValueManifestCache(t *testing.T) {
	var cache manifestCache
	m := &cachedManifest{set: "test"}
	cache.insert(m)
	if cache.get(m.set) != m {
		t.Fatal("manifest not cached")
	}
}

func TestSealedReplayCaches(t *testing.T) {
	svc, in := replayFixture(t)
	store := &countingObjectStore{ObjectStore: svc.objects, gets: map[string]int{}}
	svc.objects = store
	for i := 0; i < 3; i++ {
		for _, tc := range []struct{ args, source string }{
			{`{"id":"42","query":"red shoes"}`, "L1"},
			{`{"id":"42","query":"blue shoes"}`, "L2"},
			{`{"query":"red shoes"}`, "L2"},
		} {
			in.Mode, in.Tool, in.Args = "replay", "read", json.RawMessage(tc.args)
			resp, err := svc.Call(context.Background(), in, nil)
			if err != nil || resp.Source != tc.source {
				t.Fatalf("source=%s err=%v", resp.Source, err)
			}
		}
	}
	if len(store.gets) != 3 {
		t.Fatalf("expected manifest, index and response reads, got %v", store.gets)
	}
	for key, count := range store.gets {
		if count != 1 {
			t.Errorf("%s read %d times", key, count)
		}
	}
}

func TestConcurrentSealedSets(t *testing.T) {
	ctx := context.Background()
	svc := NewService(memoryObjects{}, nil, nil, testPolicies())
	var invocations []Invocation
	for i := range 8 {
		in := Invocation{Set: fmt.Sprintf("set-%d", i), Mode: "record", Case: "case", Tool: "read", Args: json.RawMessage(`{"id":"42"}`)}
		if _, err := svc.Call(ctx, in, func(_ context.Context, in Invocation) (Response, error) {
			return Response{Status: 200, Body: json.RawMessage(fmt.Sprintf("%q", in.Set))}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := svc.Seal(ctx, in.Set); err != nil {
			t.Fatal(err)
		}
		in.Mode = "replay"
		invocations = append(invocations, in)
	}
	store := &countingObjectStore{ObjectStore: svc.objects, gets: map[string]int{}}
	svc.objects = store
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range 32 {
				in := invocations[(worker+i)%len(invocations)]
				resp, err := svc.Call(ctx, in, nil)
				if err != nil || resp.Source != "L1" || string(resp.Body) != fmt.Sprintf("%q", in.Set) {
					t.Errorf("%s got %s source=%s err=%v", in.Set, resp.Body, resp.Source, err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(store.gets) != 24 {
		t.Fatalf("expected 8 manifests, indexes and responses, got %v", store.gets)
	}
	for key, count := range store.gets {
		if count != 1 {
			t.Fatalf("%s read %d times", key, count)
		}
	}
	t.Log("8 sets, 1024 calls, 8 manifest + 8 index + 8 response reads")
}

func TestManifestLRUEviction(t *testing.T) {
	ctx := context.Background()
	store := &countingObjectStore{ObjectStore: memoryObjects{}, gets: map[string]int{}}
	svc := NewServiceWithCacheSize(store, nil, nil, testPolicies(), 4)
	for _, set := range []string{"a", "b", "c", "d", "e"} {
		if err := svc.Seal(ctx, set); err != nil {
			t.Fatal(err)
		}
	}
	clear(store.gets) // Count replay reads after the seal-time existence checks.
	load := func(sets ...string) {
		t.Helper()
		for _, set := range sets {
			if _, err := svc.loadManifest(ctx, set); err != nil {
				t.Fatal(err)
			}
		}
	}
	load("a", "b", "c", "d", "a", "e")
	load("c", "d", "a", "e", "b")
	for _, set := range []string{"a", "b", "c", "d", "e"} {
		want := 1
		if set == "b" {
			want = 2
		}
		if got := store.gets[setRoot(set)+"index"]; got != want {
			t.Fatalf("set %s: reads=%d want=%d", set, got, want)
		}
	}
	t.Log("capacity=4 refreshed=a evicted=b retained=c,d,a,e")
}

func TestReplayIndexParity100Calls(t *testing.T) {
	ctx := context.Background()
	svc := NewService(memoryObjects{}, nil, nil, testPolicies())
	var calls []Invocation
	for i := range 100 {
		in := Invocation{Mode: "record", Set: "long", Case: "case", Tool: "poll", Args: json.RawMessage(`{"query":"red shoes"}`), Occurrence: i}
		switch i {
		case 0, 1:
			in.Tool = "read"
			in.Args = json.RawMessage(`{"id":"42","query":"red shoes"}`)
		case 2, 3:
			in.Tool = "read"
			in.Occurrence = i - 2
			in.Args = json.RawMessage(fmt.Sprintf(`{"id":"ambiguous","query":"family%d"}`, i))
		}
		if _, err := svc.Call(ctx, in, func(context.Context, Invocation) (Response, error) {
			return Response{Status: 200, Body: json.RawMessage(fmt.Sprint(i))}, nil
		}); err != nil {
			t.Fatal(err)
		}
		in.Mode = "replay"
		calls = append(calls, in)
	}
	if err := svc.Seal(ctx, "long"); err != nil {
		t.Fatal(err)
	}
	live := func(context.Context, Invocation) (Response, error) {
		return Response{Status: 200, Body: json.RawMessage(`-1`)}, nil
	}
	for i, in := range calls {
		resp, err := svc.Call(ctx, in, live)
		if err != nil || resp.Source != "L1" || string(resp.Body) != fmt.Sprint(i) {
			t.Fatalf("call %d: source=%s body=%s err=%v", i, resp.Source, resp.Body, err)
		}
	}
	one := 1
	for _, tc := range []struct {
		name, args   string
		occ          int
		biz          *int
		source, body string
	}{
		{"exact occurrence wins", `{"id":"42","query":"red shoes","nonce":9}`, 0, &one, "L1", "0"},
		{"business occurrence", `{"id":"42","query":"blue boots"}`, 0, &one, "L2", "1"},
		{"ambiguous across occurrences", `{"id":"ambiguous","query":"gamma"}`, 0, nil, "live_read", "-1"},
		{"similarity occurrence tie", `{"query":"red shoes"}`, 0, &one, "L2", "1"},
		{"similarity seal order", `{"query":"red shoes"}`, 99, nil, "L2", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := calls[0]
			in.Args, in.Occurrence, in.BusinessOccurrence = json.RawMessage(tc.args), tc.occ, tc.biz
			resp, err := svc.Call(ctx, in, live)
			if err != nil || resp.Source != tc.source || string(resp.Body) != tc.body {
				t.Fatalf("source=%s body=%s err=%v", resp.Source, resp.Body, err)
			}
		})
	}
}

type trackingLocker struct{ held bool }

func (l *trackingLocker) WithLock(_ context.Context, _ string, _ bool, op func() error) error {
	l.held = true
	defer func() { l.held = false }()
	return op()
}

func TestRecordSealDuringLive(t *testing.T) {
	objects := memoryObjects{}
	locker := &trackingLocker{}
	svc := NewService(objects, nil, locker, testPolicies())
	_, err := svc.record(context.Background(), Invocation{Set: "set"}, recordedEntry{}, func(context.Context, Invocation) (Response, error) {
		if locker.held {
			t.Fatal("live call holds recording lock")
		}
		objects[setRoot("set")+"index"] = []byte("{}")
		return Response{}, nil
	})
	if !errors.Is(err, storage.ErrExists) || len(objects) != 1 {
		t.Fatalf("err=%v objects=%v", err, objects)
	}
}

func TestSharedLoadSurvivesCancellation(t *testing.T) {
	var values sealedValues[string]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := values.get(ctx, "key", func(loadCtx context.Context, _ string) (string, error) {
		cancel()
		return "ok", loadCtx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
}
