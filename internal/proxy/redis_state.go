package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/redis/go-redis/v9"
)

type RedisStateStore struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisStateStore(client *redis.Client, ttl time.Duration) *RedisStateStore {
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	return &RedisStateStore{client: client, ttl: ttl}
}

func overlayKey(id string) string { return "replay:overlay:{" + id + "}" }

func auditKey(id string) string { return "replay:audit:{" + id + "}" }

var writeStateScript = redis.NewScript(`
if ARGV[1] ~= '' then
  redis.call('RPUSH', KEYS[1], ARGV[1])
  redis.call('EXPIRE', KEYS[1], ARGV[3])
end
if ARGV[2] ~= '' then
  redis.call('RPUSH', KEYS[2], ARGV[2])
  redis.call('EXPIRE', KEYS[2], ARGV[3])
end
return 1
`)

func (s *RedisStateStore) RecordWriteAndApplyOverlay(ctx context.Context, in Invocation, source, namespace string) error {
	return s.write(ctx, in.Execution, namespace, in.Args, writeIntent(in, source))
}

func (s *RedisStateStore) Record(ctx context.Context, in Invocation, source string) error {
	return s.write(ctx, in.Execution, "", nil, writeIntent(in, source))
}

func (s *RedisStateStore) ApplyWrite(ctx context.Context, id, namespace string, args json.RawMessage) error {
	return s.write(ctx, id, namespace, args, nil)
}

func (s *RedisStateStore) write(ctx context.Context, id, namespace string, args json.RawMessage, intent *protocol.WriteIntent) error {
	var entry string
	var fields patch
	if len(args) > 0 && json.Unmarshal(args, &fields) == nil && len(fields) > 0 {
		entry = scopedKey(namespace, entityKey(fields)) + "\n" + string(args)
	}
	if entry == "" && intent == nil {
		return nil
	}
	var row string
	if intent != nil {
		encoded, err := json.Marshal(intent)
		if err != nil {
			return err
		}
		row = string(encoded)
	}
	keys := []string{overlayKey(id), auditKey(id)}
	return writeStateScript.Run(ctx, s.client, keys, entry, row, max(1, int(s.ttl/time.Second))).Err()
}

func (s *RedisStateStore) OverlayRead(ctx context.Context, id, namespace string, args json.RawMessage, base []byte) ([]byte, bool, error) {
	var fields patch
	if json.Unmarshal(args, &fields) != nil {
		return nil, false, nil
	}
	commonKey, specificKey := scopedKey(namespace, "*"), scopedKey(namespace, entityKey(fields))
	entries, err := s.client.LRange(ctx, overlayKey(id), 0, -1).Result()
	if err != nil {
		return nil, false, err
	}
	var common, specific patch
	for _, entry := range entries {
		field, raw, found := strings.Cut(entry, "\n")
		if !found {
			return nil, false, errors.New("corrupt redis overlay entry")
		}
		var target *patch
		switch field {
		case commonKey:
			target = &common
		case specificKey:
			target = &specific
		default:
			continue
		}
		if err := json.Unmarshal([]byte(raw), target); err != nil {
			return nil, false, err
		}
	}
	body, ok := mergeOverlay(base, common, specific)
	return body, ok, nil
}

func (s *RedisStateStore) Writes(ctx context.Context, id string) ([]protocol.WriteIntent, error) {
	rows, err := s.client.LRange(ctx, auditKey(id), 0, -1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]protocol.WriteIntent, 0, len(rows))
	for _, row := range rows {
		var intent protocol.WriteIntent
		if err := json.Unmarshal([]byte(row), &intent); err != nil {
			return nil, err
		}
		out = append(out, intent)
	}
	return out, nil
}
