package configcenter

import (
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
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
}
