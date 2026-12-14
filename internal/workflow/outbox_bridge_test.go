package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
)

type publishFunc func(protocol.InferenceRequest) error

func (f publishFunc) PublishEval(_ context.Context, req protocol.InferenceRequest) error {
	return f(req)
}

func TestPublishPending(t *testing.T) {
	failure := errors.New("publish failed")
	for _, tc := range []struct {
		name string
		ids  []string
		err  error
	}{
		{"batch", []string{"a", "b"}, nil},
		{"failed publish", []string{"a"}, failure},
		{"partial failure", []string{"a", "b"}, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var published, updates []string
			store := metricStore(t, func(query string, b *pgproto3.Backend) {
				if strings.Contains(query, "SELECT wait_request") {
					b.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
						{Name: []byte("wait_request"), DataTypeOID: pgtype.JSONBOID, DataTypeSize: -1},
					}})
					for _, id := range tc.ids {
						req := protocol.InferenceRequest{RequestID: id, Lane: protocol.LaneEval}
						req.SetTaskMeta("task-"+id, 2, 3, "agent")
						raw, err := json.Marshal(req)
						if err != nil {
							t.Error(err)
						}
						b.Send(&pgproto3.DataRow{Values: [][]byte{raw}})
					}
					b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT")})
					return
				}
				mu.Lock()
				updates = append(updates, strings.Join(strings.Fields(query), " "))
				mu.Unlock()
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 1")})
			})
			bridge := OutboxBridge{Store: store, Publisher: publishFunc(func(req protocol.InferenceRequest) error {
				if req.TaskID() != "task-"+req.RequestID || req.AttemptID() != 2 || req.Step() != 3 {
					t.Errorf("published metadata: %v", req.Metadata)
				}
				mu.Lock()
				published = append(published, req.RequestID)
				mu.Unlock()
				if req.RequestID == "a" {
					return tc.err
				}
				return nil
			})}
			if err := bridge.PublishPending(context.Background()); !errors.Is(err, tc.err) {
				t.Fatalf("publish: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(published)
			if !slices.Equal(published, tc.ids) {
				t.Fatalf("published IDs: %v", published)
			}
			marked := tc.ids
			if tc.err != nil {
				marked = marked[1:]
			}
			if len(updates) != len(marked) {
				t.Fatalf("marked %d requests", len(updates))
			}
			slices.Sort(updates)
			for i, id := range marked {
				if !strings.Contains(updates[i], "SET published = true") || !strings.Contains(updates[i], "wait_id = '"+id+"'") {
					t.Fatalf("unexpected update: %s", updates[i])
				}
			}
		})
	}
}
