package release

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestNextStage(t *testing.T) {
	for _, tc := range []struct{ current, want int }{{0, 5}, {5, 25}, {25, 50}, {50, 100}} {
		if got := nextStage(tc.current); got != tc.want {
			t.Errorf("nextStage(%d)=%d, want %d", tc.current, got, tc.want)
		}
	}
}

func TestInstances(t *testing.T) {
	for _, tc := range []struct {
		csv  string
		want []string
	}{
		{" , ,", nil},
		{" gw-b, gw-a, ,gw-b,gw-a ,gw-c ", []string{"gw-b", "gw-a", "gw-c"}},
	} {
		if got := Instances(tc.csv); !slices.Equal(got, tc.want) {
			t.Errorf("Instances(%q) = %q, want %q", tc.csv, got, tc.want)
		}
	}
}

type testRow func([]uint32, ...string)

// Serve release queries over an in-memory PostgreSQL connection.
func queryPool(t *testing.T, handle func(string, testRow) string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://test@localhost/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		conn.TypeMap().RegisterDefaultPgType(protocol.RouteConfig{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(Observation{}, "jsonb")
		return nil
	}
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			b := pgproto3.NewBackend(server, server)
			if _, err := b.ReceiveStartupMessage(); err != nil {
				t.Error(err)
				return
			}
			b.Send(&pgproto3.AuthenticationOk{})
			b.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
			b.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
			row := func(types []uint32, values ...string) {
				fields := make([]pgproto3.FieldDescription, len(types))
				data := make([][]byte, len(types))
				for i, oid := range types {
					fields[i] = pgproto3.FieldDescription{Name: []byte("col"), DataTypeOID: oid, DataTypeSize: -1}
					data[i] = []byte(values[i])
				}
				b.Send(&pgproto3.RowDescription{Fields: fields})
				b.Send(&pgproto3.DataRow{Values: data})
			}
			for {
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := b.Flush(); err != nil {
					return
				}
				msg, err := b.Receive()
				if err != nil {
					return
				}
				query, ok := msg.(*pgproto3.Query)
				if !ok {
					return
				}
				tag := handle(strings.TrimSpace(query.String), row)
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
			}
		}()
		return client, nil
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func releasePool(t *testing.T, samples int, cleanupSQL chan<- string) *pgxpool.Pool {
	started := time.Now().UTC().Add(-5 * time.Second).Format("2006-01-02 15:04:05+00")
	return queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.HasPrefix(q, "DELETE FROM gateway_seconds"):
			cleanupSQL <- q
			return "DELETE 2"
		case strings.HasPrefix(q, "SELECT applied_at"):
			row([]uint32{pgtype.TimestamptzOID, pgtype.Int8OID}, started, "1")
		case strings.HasPrefix(q, "SELECT count(instance)"):
			row([]uint32{pgtype.Int8OID, pgtype.TimestamptzOID}, "1", started)
		case strings.HasPrefix(q, "SELECT count(*) = 3"):
			row([]uint32{pgtype.BoolOID}, "f")
		case strings.HasPrefix(q, "SELECT coalesce(sum(completed)"):
			row([]uint32{pgtype.Int8OID}, strconv.Itoa(samples))
		case strings.HasPrefix(q, "UPDATE"):
			return "UPDATE 1"
		default:
			return strings.ToUpper(q)
		}
		return "SELECT 1"
	})
}

func TestCleanupGatewaySeconds(t *testing.T) {
	queries := make(chan string, 1)
	ctrl := Controller{DB: releasePool(t, 0, queries)}
	for _, retention := range []time.Duration{24 * time.Hour, 2 * time.Hour} {
		before := time.Now().Add(-retention).Unix()
		n, err := ctrl.CleanupGatewaySeconds(context.Background(), retention)
		after := time.Now().Add(-retention).Unix()
		if err != nil || n != 2 {
			t.Fatalf("deleted=%d err=%v", n, err)
		}
		sql := strings.Join(strings.Fields(<-queries), " ")
		cutoff, filter, ok := strings.Cut(strings.TrimPrefix(sql, "DELETE FROM gateway_seconds WHERE unix_second < "), " AND ")
		if !ok || filter != "release_id NOT IN ( SELECT release_id FROM config_releases WHERE status IN ('CANARY', 'ACTIVATING', 'ROLLING_BACK') )" {
			t.Fatalf("expected active-release exclusion, got %s", sql)
		}
		sec, err := strconv.ParseInt(strings.Trim(cutoff, "'"), 10, 64)
		if err != nil || sec < before || sec > after {
			t.Fatalf("expected exclusive cutoff in [%d, %d], got %s", before, after, cutoff)
		}
		t.Logf("retention=%s exclusive_cutoff=%d protected=[CANARY ACTIVATING ROLLING_BACK] rows_affected=%d", retention, sec, n)
	}
}

func TestPromotionWindowAndSamples(t *testing.T) {
	for _, tc := range []struct {
		name             string
		seconds, samples int
		readMetrics      bool
	}{
		{"window still open", 60, 200, false},
		{"one sample short", 1, 199, false},
		{"window and samples met", 1, 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queried atomic.Bool
			prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				queried.Store(true)
				io.WriteString(w, `{"status":"success","data":{"result":[]}}`)
			}))
			defer prom.Close()
			c := Controller{DB: releasePool(t, tc.samples, nil), Instances: []string{"gateway"}, Prom: Prom{URL: prom.URL, Client: prom.Client()}}
			rev := int64(1)
			rel := Release{ID: "r", Revision: &rev, Status: "CANARY", Ratio: 5, Participants: []string{"gateway"}, Options: Defaults()}
			rel.Options.ObserveSeconds = tc.seconds
			rel.Options.MinSamples = 200
			if err := c.evaluateStage(context.Background(), rel, false); err != nil {
				t.Fatal(err)
			}
			if queried.Load() != tc.readMetrics {
				t.Fatalf("queried promotion metrics = %t", queried.Load())
			}
		})
	}
}
