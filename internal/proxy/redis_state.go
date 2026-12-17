package proxy

import (
	"context"
	"encoding/json"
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
if ARGV[2] ~= '' then
  local previous = redis.call('HGET', KEYS[1], ARGV[1])
  local value = ARGV[2]
  if previous then
    local merged = cjson.decode(previous)
    local patch = cjson.decode(value)
    for k, v in pairs(patch) do merged[k] = v end
    value = cjson.encode(merged)
  end
  redis.call('HSET', KEYS[1], ARGV[1], value)
  redis.call('EXPIRE', KEYS[1], ARGV[4])
end
if ARGV[3] ~= '' then
  redis.call('RPUSH', KEYS[2], ARGV[3])
  redis.call('EXPIRE', KEYS[2], ARGV[4])
end
return 1
`)

func (s *RedisStateStore) RecordWriteAndApplyOverlay(ctx context.Context, in Invocation, source string) error {
	return s.write(ctx, in.Execution, in.Args, writeIntent(in, source))
}

func (s *RedisStateStore) Record(ctx context.Context, in Invocation, source string) error {
	return s.write(ctx, in.Execution, nil, writeIntent(in, source))
}

func (s *RedisStateStore) ApplyWrite(ctx context.Context, id, _ string, args json.RawMessage) error {
	return s.write(ctx, id, args, nil)
}

func (s *RedisStateStore) write(ctx context.Context, id string, args json.RawMessage, intent *protocol.WriteIntent) error {
	var field, raw string
	var fields patch
	if len(args) > 0 && json.Unmarshal(args, &fields) == nil && len(fields) > 0 {
		field, raw = entityKey(fields), string(args)
	}
	if raw == "" && intent == nil {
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
	return writeStateScript.Run(ctx, s.client, keys, field, raw, row, max(1, int(s.ttl/time.Second))).Err()
}

func (s *RedisStateStore) OverlayRead(ctx context.Context, id, _ string, args json.RawMessage, base []byte) ([]byte, bool, error) {
	var fields patch
	if json.Unmarshal(args, &fields) != nil {
		return nil, false, nil
	}
	names := []string{"*"}
	if key := entityKey(fields); key != "*" {
		names = append(names, key)
	}
	values, err := s.client.HMGet(ctx, overlayKey(id), names...).Result()
	if err != nil {
		return nil, false, err
	}
	var patches [2]patch
	for i, v := range values {
		if v != nil {
			if err := json.Unmarshal([]byte(v.(string)), &patches[i]); err != nil {
				return nil, false, err
			}
		}
	}
	body, ok := mergeOverlay(base, patches[0], patches[1])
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
