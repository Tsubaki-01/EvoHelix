package proxy

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

type memoryObjects map[string][]byte

func (m memoryObjects) Get(_ context.Context, key string) ([]byte, error) {
	v, ok := m[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return v, nil
}
func (m memoryObjects) Create(_ context.Context, key string, value []byte) error {
	if _, ok := m[key]; ok {
		return storage.ErrExists
	}
	m[key] = append([]byte(nil), value...)
	return nil
}
func (m memoryObjects) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for key := range m {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func replayFixture(tb testing.TB) (*Service, Invocation) {
	return replayTrajectory(tb, 1)
}

func replayTrajectory(tb testing.TB, calls int) (*Service, Invocation) {
	tb.Helper()
	svc := NewService(memoryObjects{}, nil, nil, testPolicies())
	in := Invocation{Mode: "record", Set: "set", Case: "case", Tool: "read", Args: json.RawMessage(`{"id":"42","query":"red shoes"}`)}
	for i := range calls {
		in.Occurrence = i
		_, err := svc.Call(context.Background(), in, func(context.Context, Invocation) (Response, error) {
			return Response{Status: 200, Body: json.RawMessage(`{"ok":true}`)}, nil
		})
		if err != nil {
			tb.Fatal(err)
		}
	}
	if err := svc.Seal(context.Background(), in.Set); err != nil {
		tb.Fatal(err)
	}
	in.Mode = "replay"
	return svc, in
}

func BenchmarkProxyFingerprint(b *testing.B) {
	policies := testPolicies()
	args := json.RawMessage(`{"id":"42","query":"red shoes","timestamp":123}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := policies.Fingerprint("read", args); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkReplay(b *testing.B, calls int, l2 bool) {
	svc, in := replayTrajectory(b, calls)
	source := "L1"
	if l2 {
		in.Args = json.RawMessage(`{"id":"42","query":"blue shoes"}`)
		source = "L2"
	}
	ctx := context.Background()
	// Build the sealed indexes and load the last occurrence before timing warm lookups.
	if resp, err := svc.Call(ctx, in, nil); err != nil || resp.Source != source {
		b.Fatalf("source=%s err=%v", resp.Source, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := svc.Call(ctx, in, nil)
		if err != nil || resp.Source != source {
			b.Fatalf("source=%s err=%v", resp.Source, err)
		}
	}
}

func BenchmarkProxyReplayL1(b *testing.B)             { benchmarkReplay(b, 1, false) }
func BenchmarkProxyReplayL2(b *testing.B)             { benchmarkReplay(b, 1, true) }
func BenchmarkProxyReplayL1_100Calls(b *testing.B)    { benchmarkReplay(b, 100, false) }
func BenchmarkProxyReplayL2Biz_100Calls(b *testing.B) { benchmarkReplay(b, 100, true) }

func BenchmarkProxyReplayRedis(b *testing.B) {
	for _, mode := range []string{"NoExecution", "Miss", "Hit"} {
		b.Run(mode, func(b *testing.B) {
			svc, in := replayFixture(b)
			f, c := newFakeState(b)
			state := NewRedisStateStore(c, 0)
			svc.Overlay, svc.Audit = state, state
			ctx := context.Background()
			if mode != "NoExecution" {
				in.Execution = "id"
			}
			if mode == "Hit" {
				if err := state.ApplyWrite(ctx, in.Execution, "write", json.RawMessage(`{"id":"42","v":1}`)); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := svc.Call(ctx, in, nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if resp, err := svc.Call(ctx, in, nil); err != nil || resp.Source != "L1" {
					b.Fatalf("source=%s err=%v", resp.Source, err)
				}
			}
			b.StopTimer()
			f.mu.Lock()
			defer f.mu.Unlock()
			if mode == "NoExecution" && f.calls != 0 {
				b.Fatalf("redis calls=%d", f.calls)
			}
		})
	}
}
