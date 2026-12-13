package proxy

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

// RecordedCall describes one tool invocation frozen inside a sealed recording set.
type RecordedCall struct {
	Tool       string
	Args       json.RawMessage
	Occurrence int
}

var ErrAmbiguousSource = errors.New("source trace belongs to multiple cases; specify case_id")

// CallsForTrace retrieves all recorded tool calls belonging to sourceTrace in a sealed set.
func CallsForTrace(ctx context.Context, objects *storage.Objects, set, sourceTrace, caseID string) (string, []RecordedCall, error) {
	svc := NewService(objects, nil, nil, nil)
	sealed, err := svc.loadManifest(ctx, set)
	if err != nil {
		return "", nil, err
	}

	var matchedCase string
	var calls []RecordedCall
	for id, indexKey := range sealed.index {
		if caseID != "" && id != caseID {
			continue
		}
		rows, err := svc.loadCaseEntries(ctx, indexKey)
		if err != nil {
			return "", nil, err
		}
		for _, row := range rows {
			if row.Source != sourceTrace {
				continue
			}
			if matchedCase != "" && matchedCase != id {
				return "", nil, ErrAmbiguousSource
			}
			matchedCase = id
			calls = append(calls, RecordedCall{
				Tool:       row.Tool,
				Args:       row.Args,
				Occurrence: row.Occurrence,
			})
		}
	}
	if matchedCase == "" {
		return "", nil, storage.ErrNotFound
	}
	return matchedCase, calls, nil
}
