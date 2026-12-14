// Package configcenter manages versioned agent configs and etcd-watched canary routing.
package configcenter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const VersionsPrefix = "/evohelix/config/versions/"

var (
	ErrConfigNotFound = errors.New("unknown configuration")
	ErrInvalidConfig  = errors.New("version and valid JSON payload required")
	ErrConfigConflict = errors.New("version already exists with different configuration")
)

func Get(ctx context.Context, c *clientv3.Client, version string) (protocol.ConfigEnvelope, error) {
	res, err := c.Get(ctx, VersionsPrefix+version)
	if err != nil {
		return protocol.ConfigEnvelope{}, err
	}
	if len(res.Kvs) == 0 {
		return protocol.ConfigEnvelope{}, fmt.Errorf("%w %q", ErrConfigNotFound, version)
	}
	var cfg protocol.ConfigEnvelope
	return cfg, json.Unmarshal(res.Kvs[0].Value, &cfg)
}

// EnsureDefault creates a baseline only on clusters that do not already have one.
func EnsureDefault(ctx context.Context, c *clientv3.Client, version string, cfg protocol.ConfigEnvelope) error {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	key := VersionsPrefix + version
	_, err = c.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(raw))).
		Commit()
	return err
}

func Put(ctx context.Context, c *clientv3.Client, version string, cfg protocol.ConfigEnvelope) error {
	if version == "" || len(cfg.Payload) == 0 || !json.Valid(cfg.Payload) {
		return ErrInvalidConfig
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	key := VersionsPrefix + version
	res, err := c.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(raw))).
		Else(clientv3.OpGet(key)).
		Commit()
	if err != nil {
		return err
	}
	if !res.Succeeded && string(res.Responses[0].GetResponseRange().Kvs[0].Value) != string(raw) {
		return ErrConfigConflict
	}
	return nil
}
