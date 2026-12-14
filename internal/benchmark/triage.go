package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
)

const triagePrefix = "benchmark/triage/"

func triageKey(id string) (string, error) {
	key, err := storage.JSONKey(triagePrefix, id)
	if err != nil {
		return "", invalidInput("invalid triage ID")
	}
	return key, nil
}

func (s *Service) readTriage(ctx context.Context, key string) (protocol.TriageItem, error) {
	raw, err := s.Objects.Get(ctx, key)
	if err != nil {
		return protocol.TriageItem{}, err
	}
	var item protocol.TriageItem
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, fmt.Errorf("%s: %w", key, err)
	}
	if expected, err := triageKey(item.ID); err != nil || expected != key {
		return item, fmt.Errorf("invalid triage object %s", key)
	}
	return item, nil
}

func (s *Service) ListTriage(ctx context.Context, statusFilter string) ([]protocol.TriageItem, error) {
	items, err := listJSONObjects(ctx, s.Objects, triagePrefix, s.readTriage, func(item protocol.TriageItem) bool {
		return statusFilter == "" || item.Status == statusFilter
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(items, func(a, b protocol.TriageItem) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return items, nil
}

// A rescan must never reopen a reviewed lead.
func (s *Service) enqueue(ctx context.Context, b Badcase) (bool, error) {
	id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(strings.Join([]string{b.TraceID, b.ErrorType, b.ToolName, b.SignalType}, "\x00"))).String()
	now := time.Now().UTC()
	item := protocol.TriageItem{
		ID: id, TraceID: b.TraceID, ErrorType: b.ErrorType, ToolName: b.ToolName, SignalType: b.SignalType,
		Input: b.Input, CorrectionText: b.CorrectionText, Status: "pending", CreatedAt: now, UpdatedAt: now,
	}
	raw, err := json.Marshal(item)
	if err != nil {
		return false, err
	}
	key, err := triageKey(id)
	if err != nil {
		return false, err
	}
	err = s.Objects.Create(ctx, key, raw)
	if errors.Is(err, storage.ErrExists) {
		return false, nil
	}
	return err == nil, err
}

func (s *Service) saveTriage(ctx context.Context, key string, item protocol.TriageItem) (protocol.TriageItem, error) {
	item.UpdatedAt = time.Now().UTC()
	if item.CreatedAt.IsZero() {
		item.CreatedAt = item.UpdatedAt
	}
	raw, err := json.Marshal(item)
	if err != nil {
		return item, err
	}
	return item, s.Objects.Put(ctx, key, raw)
}

func (s *Service) UpsertTriage(ctx context.Context, item protocol.TriageItem) (protocol.TriageItem, error) {
	if item.TraceID == "" {
		return item, invalidInput("trace_id required")
	}
	if item.Status == "" {
		item.Status = "pending"
	}
	if item.Status != "pending" && item.Status != "approved" && item.Status != "rejected" {
		return item, invalidInput("invalid triage status")
	}
	key, err := triageKey(item.ID)
	if err != nil {
		return item, err
	}
	item.Input = MaskPII(item.Input)
	item.CorrectionText = MaskPII(item.CorrectionText)
	s.triageMu.Lock()
	defer s.triageMu.Unlock()
	old, err := s.readTriage(ctx, key)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return item, err
	}
	item.CreatedAt = old.CreatedAt
	return s.saveTriage(ctx, key, item)
}

func (s *Service) DecideTriage(ctx context.Context, id, status string, oracle *protocol.Oracle) (protocol.TriageItem, error) {
	if status != "approved" && status != "rejected" {
		return protocol.TriageItem{}, invalidInput("status must be approved or rejected")
	}
	if oracle != nil {
		if err := protocol.ValidateRubric(oracle.RubricItems); err != nil {
			return protocol.TriageItem{}, invalidInput(err.Error())
		}
		masked := maskOracle(*oracle)
		oracle = &masked
	}
	key, err := triageKey(id)
	if err != nil {
		return protocol.TriageItem{}, err
	}
	s.triageMu.Lock()
	defer s.triageMu.Unlock()
	item, err := s.readTriage(ctx, key)
	if err != nil {
		return item, err
	}
	item.Status = status
	item.Oracle = oracle
	return s.saveTriage(ctx, key, item)
}
