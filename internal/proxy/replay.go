// Package proxy implements a deterministic HTTP record-and-replay proxy with
// three-tier matching (L1 exact, L2 business-key + similarity, L3 read/write split).
package proxy

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

const sealLockNamespace = 171902

var ErrInvalidRequest = errors.New("invalid replay request")

// Invocation represents one logical tool call routed through the proxy.
type Invocation struct {
	Mode               string
	Set                string
	Case               string
	Source             string
	Execution          string
	Tool               string
	Occurrence         int
	BusinessOccurrence *int
	Args               json.RawMessage
}

// Response is the recorded or replayed HTTP tool response.
type Response struct {
	Status   int               `json:"status"`
	Body     json.RawMessage   `json:"body"`
	Metadata map[string]string `json:"metadata,omitempty"`
	Source   string            `json:"source,omitempty"`
}

// Downstream calls the live tool backend when recording or executing an L3 read fallback.
type Downstream func(context.Context, Invocation) (Response, error)

type ObjectStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Create(ctx context.Context, key string, body []byte) error
	List(ctx context.Context, prefix string) ([]string, error)
}

// SetLocker serializes Seal (exclusive) against concurrent Record calls (shared).
type SetLocker interface {
	WithLock(ctx context.Context, set string, exclusive bool, op func() error) error
}

type pgSetLocker struct {
	db *pgxpool.Pool
}

// NewPGSetLocker coordinates recording and sealing across proxy replicas via PG advisory locks.
func NewPGSetLocker(db *pgxpool.Pool) SetLocker {
	return pgSetLocker{db: db}
}

func (l pgSetLocker) WithLock(ctx context.Context, set string, exclusive bool, op func() error) error {
	return pgx.BeginFunc(ctx, l.db, func(tx pgx.Tx) error {
		query := "SELECT pg_advisory_xact_lock_shared($1, hashtext($2))"
		if exclusive {
			query = "SELECT pg_advisory_xact_lock($1, hashtext($2))"
		}
		if _, err := tx.Exec(ctx, query, sealLockNamespace, set); err != nil {
			return err
		}
		return op()
	})
}

type noopLocker struct{}

func (noopLocker) WithLock(_ context.Context, _ string, _ bool, op func() error) error { return op() }

type recordedEntry struct {
	Case       string          `json:"case"`
	Tool       string          `json:"tool"`
	Exact      string          `json:"exact"`
	Semantic   string          `json:"semantic,omitempty"`
	Tokens     []string        `json:"tokens,omitempty"`
	Source     string          `json:"source,omitempty"`
	Object     string          `json:"object"`
	Occurrence int             `json:"occurrence"`
	Args       json.RawMessage `json:"args"`
}

type manifest map[string]string // case ID -> immutable case index object key

// Service coordinates recording, sealing, and L1/L2/L3 replay resolution.
type Service struct {
	policies  *PolicyRegistry
	objects   ObjectStore
	cache     *redis.Client
	locker    SetLocker
	manifests manifestCache
	Audit     AuditStore
	Overlay   OverlayStore
	requests  *prometheus.CounterVec
	latencyMS *prometheus.HistogramVec
}

// NewService constructs a replay proxy Service from explicit dependencies.
func NewService(objects ObjectStore, cache *redis.Client, locker SetLocker, policies *PolicyRegistry) *Service {
	return NewServiceWithCacheSize(objects, cache, locker, policies, defaultManifestCapacity)
}

// NewServiceWithCacheSize limits the number of decoded sealed sets retained in memory.
func NewServiceWithCacheSize(objects ObjectStore, cache *redis.Client, locker SetLocker, policies *PolicyRegistry, capacity int) *Service {
	if locker == nil {
		locker = noopLocker{}
	}
	if policies == nil {
		policies = NewPolicyRegistry(nil)
	}
	return &Service{
		Audit:     &writeAudit{},
		manifests: manifestCache{capacity: max(1, capacity)},
		requests:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_proxy_requests_total", Help: "Proxy calls by mode and resolved tier."}, []string{"mode", "tier"}),
		latencyMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "evohelix_proxy_latency_ms", Help: "Proxy call latency in milliseconds.", Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000}}, []string{"mode", "tier"}),
		policies:  policies,
		objects:   objects,
		cache:     cache,
		locker:    locker,
	}
}

func (s *Service) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(s.requests, s.latencyMS)
}

func (s *Service) Policies() *PolicyRegistry { return s.policies }

func segment(v string) string { return base64.RawURLEncoding.EncodeToString([]byte(v)) }
func setRoot(set string) string {
	return "recordings/" + segment(set) + "/"
}

func (s *Service) readCached(ctx context.Context, key string) ([]byte, error) {
	redisKey := "evo:record:" + key
	if s.cache != nil {
		if b, err := s.cache.Get(ctx, redisKey).Bytes(); err == nil {
			return b, nil
		}
	}
	b, err := s.objects.Get(ctx, key)
	if err == nil && s.cache != nil {
		_ = s.cache.Set(ctx, redisKey, b, time.Hour).Err()
	}
	return b, err
}

func (s *Service) loadCaseEntries(ctx context.Context, key string) ([]recordedEntry, error) {
	if key == "" {
		return nil, nil
	}
	raw, err := s.readCached(ctx, key)
	if err != nil {
		return nil, err
	}
	var rows []recordedEntry
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func (s *Service) readResponse(ctx context.Context, objectKey string) (Response, error) {
	raw, err := s.readCached(ctx, objectKey)
	if err != nil {
		return Response{}, err
	}
	var resp Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		return Response{}, err
	}
	return resp, nil
}

func entryKey(prefix string, row recordedEntry) string {
	return prefix + segment(row.Case) + "/" + row.Tool + "/" + row.Exact + "/" + strconv.Itoa(row.Occurrence)
}

func (s *Service) loadStoredResponse(ctx context.Context, raw []byte, source string) (Response, error) {
	var row recordedEntry
	if err := json.Unmarshal(raw, &row); err != nil {
		return Response{}, err
	}
	resp, err := s.readResponse(ctx, row.Object)
	resp.Source = source
	return resp, err
}

func (s *Service) storeEntry(ctx context.Context, prefix string, row recordedEntry, resp Response) (Response, error) {
	row.Object = "recording-objects/" + uuid.NewString()
	respBytes, err := json.Marshal(resp)
	if err != nil {
		return Response{}, err
	}
	if err := s.objects.Create(ctx, row.Object, respBytes); err != nil {
		return Response{}, err
	}

	rowBytes, err := json.Marshal(row)
	if err != nil {
		return Response{}, err
	}
	key := entryKey(prefix, row)
	if err := s.objects.Create(ctx, key, rowBytes); errors.Is(err, storage.ErrExists) {
		existing, err := s.objects.Get(ctx, key)
		if err != nil {
			return Response{}, err
		}
		return s.loadStoredResponse(ctx, existing, resp.Source)
	} else if err != nil {
		return Response{}, err
	}
	return resp, nil
}

// Call executes one tool invocation in "record" or "replay" mode.
func (s *Service) Call(ctx context.Context, in Invocation, live Downstream) (resp Response, err error) {
	start := time.Now()
	mode := in.Mode
	if mode != "record" && mode != "replay" {
		mode = "unknown"
	}
	tier := "error"
	defer func() {
		if err != nil {
			tier = "error"
		}
		s.requests.WithLabelValues(mode, tier).Inc()
		s.latencyMS.WithLabelValues(mode, tier).Observe(float64(time.Since(start)) / float64(time.Millisecond))
	}()
	fp, err := s.policies.prepare(in.Tool, in.Args)
	if err != nil {
		return Response{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if in.Set == "" || in.Case == "" || in.Occurrence < 0 || (in.BusinessOccurrence != nil && *in.BusinessOccurrence < 0) {
		return Response{}, fmt.Errorf("%w: recording set, case ID, and nonnegative occurrence required", ErrInvalidRequest)
	}

	row := recordedEntry{
		Case:       in.Case,
		Tool:       in.Tool,
		Exact:      fp.exact,
		Occurrence: in.Occurrence,
		Source:     in.Source,
		Args:       in.Args,
	}

	switch in.Mode {
	case "record":
		tier = "record"
		row.Semantic, row.Tokens = fp.semantic(), fp.tokens()
		return s.record(ctx, in, row, live)
	case "replay":
		resp, tier, err = s.replay(ctx, in, row, fp, live)
		return resp, err
	default:
		return Response{}, fmt.Errorf("%w: unknown replay mode %q", ErrInvalidRequest, in.Mode)
	}
}

func (s *Service) checkUnsealed(ctx context.Context, set string) error {
	_, err := s.objects.Get(ctx, setRoot(set)+"index")
	if err == nil {
		return storage.ErrExists
	}
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	}
	return err
}

func (s *Service) record(ctx context.Context, in Invocation, row recordedEntry, live Downstream) (Response, error) {
	if err := s.checkUnsealed(ctx, in.Set); err != nil {
		return Response{}, err
	}
	resp, err := live(ctx, in)
	if err != nil {
		return Response{}, err
	}
	resp.Source = "record"
	var out Response
	err = s.locker.WithLock(ctx, in.Set, false, func() error {
		if err := s.checkUnsealed(ctx, in.Set); err != nil {
			return err
		}
		out, err = s.storeEntry(ctx, setRoot(in.Set)+"draft/", row, resp)
		return err
	})
	return out, err
}

func (s *Service) replay(ctx context.Context, in Invocation, row recordedEntry, fp fingerprint, live Downstream) (Response, string, error) {
	sealed, err := s.loadManifest(ctx, in.Set)
	if err != nil {
		return Response{}, "error", err
	}
	entries, err := sealed.entries.get(ctx, sealed.index[in.Case], s.loadIndexedCase)
	if err != nil {
		return Response{}, "error", err
	}

	policy := fp.policy
	obj := entries.exact[exactKey{in.Tool, row.Exact, in.Occurrence}]
	tier := "L1"
	source := "L1"
	if obj == "" && policy.ReadOnly {
		occ := in.Occurrence
		if in.BusinessOccurrence != nil {
			occ = *in.BusinessOccurrence
		}
		source = "L2"
		row.Semantic = fp.semantic()
		if group := entries.biz[bizKey{in.Tool, row.Semantic}]; group != nil && !group.ambiguous {
			obj = group.byOcc[occ]
			tier = "L2_biz"
		}
		if obj == "" {
			row.Tokens = fp.tokens()
			obj = matchSimilarity(entries.byTool[in.Tool], row.Tokens, occ, policy.minSimilarity())
			tier = "L2_sim"
		}
	}
	var resp Response
	switch {
	case obj != "":
		resp, err = sealed.responses.get(ctx, obj, s.readResponse)
		resp.Source = source
	case policy.ReadOnly:
		tier = "L3_live_read"
		resp, err = s.liveReadWithBackfill(ctx, in, row, live)
	default:
		tier = "L3_write_mock"
		resp = policy.safeMockResponse()
		source = "mock_write"
	}
	if err != nil || in.Execution == "" {
		return resp, tier, err
	}
	if !policy.ReadOnly {
		err = s.recordWrite(ctx, in, source, policy.OverlayNamespace)
	} else if s.Overlay != nil {
		var body []byte
		var ok bool
		body, ok, err = s.Overlay.OverlayRead(ctx, in.Execution, policy.OverlayNamespace, in.Args, resp.Body)
		if ok {
			resp.Body = body
		}
	}
	if err != nil {
		return Response{}, "error", err
	}
	return resp, tier, nil
}

func (s *Service) recordWrite(ctx context.Context, in Invocation, source, namespace string) error {
	if state, ok := s.Overlay.(*RedisStateStore); ok && s.Audit == state {
		return state.RecordWriteAndApplyOverlay(ctx, in, source, namespace)
	}
	if s.Audit != nil {
		if err := s.Audit.Record(ctx, in, source); err != nil {
			return err
		}
	}
	if s.Overlay != nil {
		return s.Overlay.ApplyWrite(ctx, in.Execution, namespace, in.Args)
	}
	return nil
}

func matchSimilarity(entries []recordedEntry, queryTokens []string, occurrence int, minScore float64) string {
	if len(queryTokens) == 0 {
		return ""
	}
	bestScore := 0.0
	bestObj := ""
	for _, e := range entries {
		if len(e.Tokens) == 0 {
			continue
		}
		score := jaccardSimilarity(queryTokens, e.Tokens)
		if score < minScore {
			continue
		}
		if score > bestScore || (score == bestScore && e.Occurrence == occurrence) {
			bestScore = score
			bestObj = e.Object
		}
	}
	return bestObj
}

func (s *Service) liveReadWithBackfill(ctx context.Context, in Invocation, row recordedEntry, live Downstream) (Response, error) {
	prefix := setRoot(in.Set) + "live-cache/"
	if existing, err := s.objects.Get(ctx, entryKey(prefix, row)); err == nil {
		return s.loadStoredResponse(ctx, existing, "live_read")
	} else if !errors.Is(err, storage.ErrNotFound) {
		return Response{}, err
	}

	resp, err := live(ctx, in)
	if err != nil {
		return Response{}, err
	}
	resp.Source = "live_read"
	return s.storeEntry(ctx, prefix, row, resp)
}

// Seal freezes all draft recordings for set into an immutable per-case manifest.
func (s *Service) Seal(ctx context.Context, set string) error {
	return s.locker.WithLock(ctx, set, true, func() error {
		if err := s.checkUnsealed(ctx, set); err != nil {
			return err
		}
		keys, err := s.objects.List(ctx, setRoot(set)+"draft/")
		if err != nil {
			return err
		}
		byCase := make(map[string][]recordedEntry)
		for _, k := range keys {
			raw, err := s.objects.Get(ctx, k)
			if err != nil {
				return err
			}
			var row recordedEntry
			if err := json.Unmarshal(raw, &row); err != nil {
				return err
			}
			byCase[row.Case] = append(byCase[row.Case], row)
		}

		idx := make(manifest, len(byCase))
		for caseID, rows := range byCase {
			sort.Slice(rows, func(i, j int) bool {
				a, b := rows[i], rows[j]
				if a.Tool != b.Tool {
					return a.Tool < b.Tool
				}
				if a.Exact != b.Exact {
					return a.Exact < b.Exact
				}
				return a.Occurrence < b.Occurrence
			})
			key := "recording-indexes/" + uuid.NewString()
			data, err := json.Marshal(rows)
			if err != nil {
				return err
			}
			if err := s.objects.Create(ctx, key, data); err != nil {
				return err
			}
			idx[caseID] = key
		}

		manifestBytes, err := json.Marshal(idx)
		if err != nil {
			return err
		}
		return s.objects.Create(ctx, setRoot(set)+"index", manifestBytes)
	})
}
