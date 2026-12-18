package release

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type gatewayIDs []string

func (ids *gatewayIDs) Active() []string { return *ids }

type stableRoute struct{ clientv3.KV }

func (stableRoute) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{}, nil
}

func TestGetRoute(t *testing.T) {
	mux := http.NewServeMux()
	Controller{Etcd: &clientv3.Client{KV: stableRoute{}}}.Handle(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/route", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"stable_version":"stable"`) {
		t.Fatal(w.Code, w.Body)
	}
}

func TestDiscoveryFallbackAndGauge(t *testing.T) {
	c := Controller{Etcd: &clientv3.Client{KV: stableRoute{}}, Instances: []string{"static"}}
	if !slices.Equal(c.activeParticipants(), c.Instances) {
		t.Fatal("missing static fallback")
	}
	var ids gatewayIDs
	c.Discovery = &ids
	if !slices.Equal(c.activeParticipants(), c.Instances) {
		t.Fatal("missing cold-start fallback")
	}
	mux := http.NewServeMux()
	c.Handle(mux)
	for _, active := range []gatewayIDs{{"gw-1", "gw-2"}, {"gw-1", "gw-2", "gw-3"}, {"gw-2", "gw-3"}} {
		ids = active
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), "evohelix_release_active_gateways "+strconv.Itoa(len(ids))+"\n") {
			t.Fatalf("active=%v metrics=%s", ids, w.Body)
		}
	}
}

func TestPromotionRechecksLiveGateways(t *testing.T) {
	ids := gatewayIDs{"gw-2", "gw-3"}
	c := Controller{Discovery: &ids, Etcd: &clientv3.Client{KV: stableRoute{}}}
	checked := make(chan bool, 1)
	c.DB = queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.Contains(q, "FROM unnest("):
			checked <- strings.Contains(strings.ReplaceAll(q, `"`, ""), "{gw-2,gw-3,gw-4}") && !strings.Contains(q, "gw-1")
			row([]uint32{pgtype.BoolOID}, "t") // gw-4 has not acknowledged the target revision.
		case strings.HasPrefix(q, "SELECT EXISTS"):
			row([]uint32{pgtype.BoolOID}, "f")
		case strings.Contains(q, "nextval") || strings.HasPrefix(q, "UPDATE"):
			t.Errorf("advanced despite gateway drift: %s", q)
		}
		return "SELECT 1"
	})
	now, rev := time.Now(), int64(1)
	rel := Release{ID: "r", Status: "CANARY", Parent: "stable", Started: &now, Revision: &rev, Participants: c.activeParticipants()}
	ids = append(ids, "gw-4")
	if err := c.decide(context.Background(), rel, false, "promote", Observation{}); err != nil {
		t.Fatal(err)
	}
	if len(checked) != 1 || !<-checked {
		t.Fatal("promotion did not recheck current membership")
	}
	t.Log("observed=[gw-2 gw-3] decision=[gw-2 gw-3 gw-4] drift held promotion")
}

func TestUnchangedConvergenceAndEmptyPromotion(t *testing.T) {
	const stamp = "2026-12-01 00:00:00+00"
	s := releaseStore{db: queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.HasPrefix(q, "SELECT applied_at"):
			row([]uint32{1184, 20}, stamp, "1")
		case strings.HasPrefix(q, "SELECT count(instance)"):
			row([]uint32{20, 1184}, "1", stamp)
		case strings.HasPrefix(q, "SELECT EXISTS"):
			row([]uint32{16}, "f")
		case strings.HasPrefix(q, "UPDATE"), strings.Contains(q, "nextval"):
			t.Errorf("unexpected write: %s", q)
			return "ERROR unexpected write"
		}
		return "SELECT 1"
	})}
	started := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	rel := Release{ID: "r", Status: "CANARY", Started: &started, Participants: []string{"gw"}}
	if _, err := s.checkConvergence(context.Background(), &rel, []string{"gw"}); err != nil {
		t.Error(err)
	}
	if err := s.recordDecision(context.Background(), rel, "", false, "promote", Observation{}, nil); err != nil {
		t.Error(err)
	}
}

func TestDynamicGatewayQuorum(t *testing.T) {
	var ids gatewayIDs
	c := Controller{Discovery: &ids, Instances: []string{"static"}, Etcd: &clientv3.Client{KV: stableRoute{}}}
	rev := int64(1)
	rel := Release{ID: "r", Status: "CANARY", Parent: "stable", Candidate: "candidate", Ratio: 5, Revision: &rev, Generation: 1,
		Participants: []string{"gw-1", "gw-2"}, Options: Options{ObserveSeconds: 1, MinSamples: 100}}
	for _, tc := range []struct {
		name         string
		active       gatewayIDs
		ready, fatal bool
	}{
		{"initial", gatewayIDs{"gw-1", "gw-2"}, true, false},
		{"join_pending", gatewayIDs{"gw-1", "gw-2", "gw-3"}, false, false},
		{"departed", gatewayIDs{"gw-2", "gw-3"}, true, false},
		{"fatal_after_departure", gatewayIDs{"gw-2", "gw-3"}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids = tc.active
			expected := "{" + strings.Join(ids, ",") + "}"
			started := time.Now().UTC().Add(-5 * time.Second).Format("2006-01-02 15:04:05+00")
			observed := make(chan string, 16)
			c.DB = queryPool(t, func(q string, row testRow) string {
				q = strings.Join(strings.Fields(q), " ")
				live := strings.Contains(strings.ReplaceAll(q, `"`, ""), expected)
				switch {
				case strings.HasPrefix(q, "SELECT applied_at"):
					row([]uint32{pgtype.TimestamptzOID, pgtype.Int8OID}, started, "1")
				case strings.HasPrefix(q, "SELECT count(instance)"):
					if !live {
						t.Errorf("stale convergence query: %s", q)
					}
					// Only two members report, including gw-3 once gw-1 has left.
					row([]uint32{pgtype.Int8OID, pgtype.TimestamptzOID}, "2", started)
				case strings.HasPrefix(q, "UPDATE config_releases SET started_at"):
					if !live || strings.Contains(q, "coalesce(gateway_instances") {
						t.Errorf("stale membership update: %s", q)
					}
					if !strings.Contains(strings.ToLower(q), "started_at = null") {
						observed <- "converged"
					}
					return "UPDATE 1"
				case strings.HasPrefix(q, "SELECT count(*) = 3"):
					plain := strings.ReplaceAll(q, "'", "")
					if !live || !strings.Contains(plain, "HAVING count(*) = "+strconv.Itoa(len(tc.active))) {
						t.Errorf("wrong fatal quorum: %s", q)
					}
					observed <- "fast"
					row([]uint32{pgtype.BoolOID}, strconv.FormatBool(tc.fatal && live))
				case strings.HasPrefix(q, "SELECT coalesce(sum(completed)"):
					if !live {
						t.Errorf("stale sample query: %s", q)
					}
					observed <- "samples"
					row([]uint32{pgtype.Int8OID}, "0")
				case strings.HasPrefix(q, "SELECT EXISTS"):
					row([]uint32{pgtype.BoolOID}, "f")
				case strings.HasPrefix(q, "SELECT nextval"):
					row([]uint32{pgtype.Int8OID}, "2")
				case strings.HasPrefix(q, "UPDATE config_releases SET status"):
					if !live || !strings.Contains(q, "ROLLING_BACK") || strings.Contains(q, "coalesce(gateway_instances") {
						t.Errorf("wrong rollback decision: %s", q)
					}
					return "UPDATE 1"
				case strings.HasPrefix(q, "INSERT INTO release_history"):
					if !strings.Contains(q, "three complete fatal error buckets") {
						t.Errorf("unexpected reason: %s", q)
					}
					observed <- "rollback"
					return "INSERT 0 1"
				case strings.HasPrefix(q, "UPDATE"):
					return "UPDATE 1"
				default:
					return strings.ToUpper(q)
				}
				return "SELECT 1"
			})
			if err := c.evaluateStage(context.Background(), rel, false); err != nil {
				t.Fatal(err)
			}
			close(observed)
			var steps []string
			for step := range observed {
				steps = append(steps, step)
			}
			want := []string{"fast"}
			if tc.ready {
				want = []string{"converged", "fast", "samples"}
			}
			if tc.fatal {
				want = []string{"converged", "fast", "rollback"}
			}
			if !slices.Equal(steps, want) {
				t.Fatalf("steps=%v want=%v", steps, want)
			}
			t.Logf("participants=%v steps=%v", tc.active, steps)
		})
	}
}
