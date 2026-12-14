package configcenter

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestSnapshotChoose(t *testing.T) {
	for _, tc := range []struct {
		name, candidate string
		ratio, min, max int
	}{
		{"control", "b", 0, 0, 0},
		{"candidate", "b", 100, 1000, 1000},
		{"quarter", "b", 25, 210, 290},
		{"empty candidate", "", 100, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := Snapshot{
				Route:           Route{Stable: "a", Candidate: tc.candidate, Ratio: tc.ratio},
				StableConfig:    protocol.ConfigEnvelope{Model: "stable"},
				CandidateConfig: protocol.ConfigEnvelope{Model: "new"},
			}
			candidates := 0
			for i := 0; i < 1000; i++ {
				id := fmt.Sprintf("session-%d", i)
				version, cohort, cfg := s.Choose(id)
				v, c, again := s.Choose(id)
				if version != v || cohort != c || cfg.Model != again.Model {
					t.Fatalf("session %s changed routes", id)
				}
				switch {
				case cohort == "candidate" && version == "b" && cfg.Model == "new":
					candidates++
				case cohort == "control" && version == "a" && cfg.Model == "stable":
				default:
					t.Fatalf("session %s: %s %s %s", id, version, cohort, cfg.Model)
				}
			}
			if candidates < tc.min || candidates > tc.max {
				t.Fatalf("candidate count = %d/1000", candidates)
			}
		})
	}
}

func TestStableSnapshotRoundTrip(t *testing.T) {
	cfg, err := protocol.EncodeAgentConfig("m", protocol.AgentConfigPayload{System: "answer"}, map[string]string{"owner": "test"})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "router", "stable.json")
	writer := Router{snapshotFile: path}
	if err := writer.persistStableSnapshot("v2", cfg); err != nil {
		t.Fatal(err)
	}
	reader := Router{snapshotFile: path}
	if err := reader.loadLocalSnapshot(); err != nil {
		t.Fatal(err)
	}
	if got := reader.Current(); got.Route != (Route{Stable: "v2"}) || !reflect.DeepEqual(got.StableConfig, cfg) {
		t.Fatalf("restored snapshot = %+v", got)
	}
	if entries, err := os.ReadDir(filepath.Dir(path)); err != nil || len(entries) != 1 || entries[0].Name() != "stable.json" {
		t.Fatalf("snapshot files=%v err=%v", entries, err)
	}
}

type routeSource struct {
	clientv3.KV
	clientv3.Watcher
	config   []byte
	reads    int
	reload   chan struct{}
	watching chan struct{}
	retrying chan struct{}
	watch    chan clientv3.WatchResponse
}

func (s *routeSource) Get(ctx context.Context, key string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	resp := &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 42}}
	switch key {
	case RouteKey:
		s.reads++
		version := "v3"
		if s.reads == 1 {
			// The route exists but its config cannot be resolved. Recovery needs a full reload.
			version = "missing"
		} else {
			if s.reads == 3 {
				close(s.retrying)
			}
			select {
			case <-s.reload:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		raw, _ := json.Marshal(Route{Stable: version})
		resp.Kvs = []*mvccpb.KeyValue{{ModRevision: 42, Value: raw}}
	case VersionsPrefix + "v3", VersionsPrefix + "stable":
		resp.Kvs = []*mvccpb.KeyValue{{Value: s.config}}
	}
	return resp, nil
}

func (s *routeSource) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	close(s.watching)
	return s.watch
}

func TestRouterDegradedMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "router", "stable.json")
	cfg, err := protocol.EncodeAgentConfig("m", protocol.AgentConfigPayload{System: "local"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := (&Router{snapshotFile: path}).persistStableSnapshot("v2", cfg); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	source := &routeSource{
		config: raw, reload: make(chan struct{}), watching: make(chan struct{}),
		retrying: make(chan struct{}), watch: make(chan clientv3.WatchResponse),
	}
	router, err := NewRouter(ctx, &clientv3.Client{KV: source, Watcher: source}, path)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	router.RegisterMetrics(reg)
	check := func(want float64, stable string) {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		got := -1.0
		for _, family := range families {
			if family.GetName() == "evohelix_config_degraded_mode" {
				got = family.Metric[0].GetGauge().GetValue()
			}
		}
		if got != want || router.Degraded() != (want == 1) || router.Current().Stable != stable {
			t.Fatalf("gauge=%g route=%+v", got, router.Current())
		}
		t.Logf("stable=%s revision=%d evohelix_config_degraded_mode=%g", stable, router.Current().Revision, got)
	}
	check(1, "v2")
	select {
	case source.reload <- struct{}{}:
	case <-source.watching:
		t.Fatal("watch resumed without reloading the failed config")
	case <-ctx.Done():
		t.Fatal("no retry")
	}
	select {
	case <-source.watching:
	case <-ctx.Done():
		t.Fatal("failed to apply fresh route")
	}
	check(0, "v3")
	reader := Router{snapshotFile: path}
	if err := reader.loadLocalSnapshot(); err != nil || reader.Current().Stable != "v3" {
		t.Fatalf("persisted snapshot=%+v err=%v", reader.Current(), err)
	}
	source.watch <- clientv3.WatchResponse{Events: []*clientv3.Event{{Type: clientv3.EventTypeDelete, Kv: &mvccpb.KeyValue{ModRevision: 43}}}}
	select {
	case source.watch <- clientv3.WatchResponse{}:
	case <-ctx.Done():
		t.Fatal("route deletion did not resume watching")
	}
	check(0, "stable")
	if router.Current().Revision != 43 {
		t.Fatal(router.Current())
	}
	close(source.watch)
	select {
	case <-source.retrying:
	case <-ctx.Done():
		t.Fatal("watch loss did not trigger a reload")
	}
	check(1, "stable")
}
