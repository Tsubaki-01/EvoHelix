package configcenter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const RouteKey = "/evohelix/config/route"

// Route is the etcd-replicated canary routing pointer.
type Route = protocol.RouteConfig

// Snapshot holds an immutable in-memory route and its resolved configs.
type Snapshot struct {
	Route
	StableConfig    protocol.ConfigEnvelope `json:"stable_config"`
	CandidateConfig protocol.ConfigEnvelope `json:"candidate_config,omitempty"`
	Revision        int64                   `json:"revision"`
}

// Choose deterministically hashes sessionID via CRC32 into [0, 99] so multi-turn
// conversations remain pinned to one prompt/model version throughout a rollout.
func (s Snapshot) Choose(sessionID string) (version, cohort string, cfg protocol.ConfigEnvelope) {
	if s.Ratio > 0 && s.Candidate != "" && int(crc32.ChecksumIEEE([]byte(sessionID))%100) < s.Ratio {
		return s.Candidate, "candidate", s.CandidateConfig
	}
	return s.Stable, "control", s.StableConfig
}

// Router watches etcd for sub-second route hot-reloads, persists a local stable
// fallback snapshot for etcd outages, and explicitly rebuilds on ErrCompacted.
type Router struct {
	etcd              *clientv3.Client
	snapshotFile      string
	snapshot          atomic.Pointer[Snapshot]
	degraded          atomic.Int32
	compactedReloads  atomic.Int64
	snapshotWriteErrs atomic.Int64
}

func (r *Router) Current() *Snapshot { return r.snapshot.Load() }

func (r *Router) Degraded() bool { return r.degraded.Load() != 0 }

// RegisterMetrics exports route freshness, watch compaction and snapshot write errors.
func (r *Router) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "evohelix_config_degraded_mode",
			Help: "One while serving a fallback route pending a successful etcd reload.",
		}, func() float64 { return float64(r.degraded.Load()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "evohelix_config_watch_compacted_total",
			Help: "Number of full etcd route reloads triggered by ErrCompacted.",
		}, func() float64 { return float64(r.compactedReloads.Load()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "evohelix_config_snapshot_write_errors_total",
			Help: "Non-fatal errors persisting the local stable fallback snapshot.",
		}, func() float64 { return float64(r.snapshotWriteErrs.Load()) }),
	)
}

func NewRouter(ctx context.Context, etcd *clientv3.Client, snapshotFile string) (*Router, error) {
	r := &Router{etcd: etcd, snapshotFile: snapshotFile}
	loadCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	rev, err := r.reload(loadCtx)
	cancel()
	if err != nil {
		if loadErr := r.loadLocalSnapshot(); loadErr != nil {
			return nil, fmt.Errorf("load etcd route (%w) and local snapshot (%v)", err, loadErr)
		}
		slog.Warn("configcenter.degraded_to_local_snapshot", "file", snapshotFile, "error", err)
	}
	go r.watchLoop(ctx, rev)
	return r, nil
}

func (r *Router) loadLocalSnapshot() error {
	raw, err := os.ReadFile(r.snapshotFile)
	if err != nil {
		return err
	}
	var cached Snapshot
	if err := json.Unmarshal(raw, &cached); err != nil {
		return err
	}
	r.snapshot.Store(&cached)
	r.degraded.Store(1)
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if runtime.GOOS == "windows" && (errors.Is(err, syscall.EINVAL) || errors.Is(err, os.ErrPermission)) {
		err = nil
	}
	return errors.Join(err, d.Close())
}

func (r *Router) persistStableSnapshot(version string, cfg protocol.ConfigEnvelope) error {
	if r.snapshotFile == "" {
		return nil
	}
	local := Snapshot{Route: Route{Stable: version}, StableConfig: cfg}
	raw, err := json.Marshal(local)
	if err != nil {
		return err
	}
	dir := filepath.Dir(r.snapshotFile)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "stable-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(raw); err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(tmp.Name(), r.snapshotFile); err != nil {
		return err
	}
	return syncDir(dir)
}

func (r *Router) apply(ctx context.Context, route Route, modRev int64) error {
	stableCfg, err := Get(ctx, r.etcd, route.Stable)
	if err != nil {
		return err
	}
	snap := Snapshot{Route: route, StableConfig: stableCfg, Revision: modRev}
	if route.Candidate != "" {
		snap.CandidateConfig, err = Get(ctx, r.etcd, route.Candidate)
		if err != nil {
			return err
		}
	}

	// Update in-memory routing immediately so local disk failures never block rollbacks.
	prev := r.Current()
	r.snapshot.Store(&snap)
	r.degraded.Store(0)
	slog.Info("gateway.route.applied", "generation", route.Generation, "revision", modRev, "ratio", route.Ratio, "stable", route.Stable)

	if prev == nil || prev.Stable != route.Stable {
		if err := r.persistStableSnapshot(route.Stable, stableCfg); err != nil {
			r.snapshotWriteErrs.Add(1)
			slog.Warn("configcenter.snapshot_write_failed", "file", r.snapshotFile, "error", err)
		}
	}
	return nil
}

func (r *Router) reload(ctx context.Context) (int64, error) {
	resp, err := r.etcd.Get(ctx, RouteKey)
	if err != nil {
		return 0, err
	}
	route := Route{Stable: "stable"}
	var modRev int64
	if len(resp.Kvs) > 0 {
		if err := json.Unmarshal(resp.Kvs[0].Value, &route); err != nil {
			return 0, err
		}
		modRev = resp.Kvs[0].ModRevision
	}
	if err := r.apply(ctx, route, modRev); err != nil {
		return 0, err
	}
	return resp.Header.Revision, nil
}

func (r *Router) watchLoop(ctx context.Context, rev int64) {
	for ctx.Err() == nil {
		if rev == 0 {
			var err error
			rev, err = r.reload(ctx)
			if err != nil {
				r.degraded.Store(1)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
				continue
			}
		}

		watchCtx, cancel := context.WithCancel(ctx)
	watch:
		for batch := range r.etcd.Watch(watchCtx, RouteKey, clientv3.WithRev(rev+1)) {
			if err := batch.Err(); err != nil {
				if errors.Is(err, rpctypes.ErrCompacted) || batch.CompactRevision > 0 {
					r.compactedReloads.Add(1)
					slog.Warn("configcenter.watch_compacted", "compact_rev", batch.CompactRevision, "from_rev", rev)
				} else if ctx.Err() == nil {
					slog.Warn("configcenter.watch_error", "error", err)
				}
				break watch
			}
			for _, ev := range batch.Events {
				var route Route
				if err := json.Unmarshal(ev.Kv.Value, &route); err != nil {
					slog.Warn("configcenter.decode_route", "error", err)
					break watch
				}
				if err := r.apply(ctx, route, ev.Kv.ModRevision); err != nil {
					slog.Warn("configcenter.apply_route", "error", err)
					break watch
				}
				rev = ev.Kv.ModRevision
			}
		}
		cancel()
		if ctx.Err() == nil {
			r.degraded.Store(1)
		}
		rev = 0 // Force a full state reload before re-opening the watch.
	}
}

// ApplyRoute atomically advances etcd RouteKey via generation CAS, fencing out-of-order writes.
func ApplyRoute(ctx context.Context, c *clientv3.Client, next Route) (int64, error) {
	raw, err := json.Marshal(next)
	if err != nil {
		return 0, err
	}
	for ctx.Err() == nil {
		cur, err := c.Get(ctx, RouteKey)
		if err != nil {
			return 0, err
		}
		var modRev int64
		if len(cur.Kvs) > 0 {
			kv := cur.Kvs[0]
			var prev Route
			if err := json.Unmarshal(kv.Value, &prev); err != nil {
				return 0, err
			}
			if prev.Generation > next.Generation {
				return 0, errors.New("route generation superseded")
			}
			if prev.Generation == next.Generation {
				return kv.ModRevision, nil
			}
			modRev = kv.ModRevision
		}
		txn, err := c.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(RouteKey), "=", modRev)).
			Then(clientv3.OpPut(RouteKey, string(raw))).
			Commit()
		if err != nil {
			return 0, err
		}
		if txn.Succeeded {
			return txn.Header.Revision, nil
		}
	}
	return 0, ctx.Err()
}
