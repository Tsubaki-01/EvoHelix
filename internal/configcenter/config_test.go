package configcenter

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type defaultKV struct {
	clientv3.KV
	txn *defaultTxn
}

func (kv defaultKV) Txn(context.Context) clientv3.Txn { return kv.txn }

type defaultTxn struct {
	clientv3.Txn
	condition clientv3.Cmp
	put       clientv3.Op
}

func (tx *defaultTxn) If(c ...clientv3.Cmp) clientv3.Txn    { tx.condition = c[0]; return tx }
func (tx *defaultTxn) Then(ops ...clientv3.Op) clientv3.Txn { tx.put = ops[0]; return tx }
func (tx *defaultTxn) Commit() (*clientv3.TxnResponse, error) {
	return &clientv3.TxnResponse{Succeeded: false}, nil
}

func TestEnsureDefaultKeepsExistingVersion(t *testing.T) {
	tx := &defaultTxn{}
	c := &clientv3.Client{KV: defaultKV{txn: tx}}
	cfg := protocol.ConfigEnvelope{Model: "test", Payload: json.RawMessage(`{}`)}
	if err := EnsureDefault(context.Background(), c, "stable", cfg); err != nil {
		t.Fatal(err)
	}
	key := VersionsPrefix + "stable"
	cmp := etcdserverpb.Compare(tx.condition)
	raw, _ := json.Marshal(cfg)
	if string(cmp.Key) != key || cmp.Target != etcdserverpb.Compare_CREATE || cmp.Result != etcdserverpb.Compare_EQUAL || cmp.GetCreateRevision() != 0 ||
		!tx.put.IsPut() || string(tx.put.KeyBytes()) != key || string(tx.put.ValueBytes()) != string(raw) {
		t.Fatalf("unexpected default transaction: %v %v", &cmp, tx.put)
	}
}

func TestPutRejectsInvalidPayload(t *testing.T) {
	for _, payload := range []json.RawMessage{nil, json.RawMessage(`{`)} {
		if err := Put(context.Background(), nil, "v1", protocol.ConfigEnvelope{Model: "m", Payload: payload}); err == nil {
			t.Fatalf("accepted invalid payload %q", payload)
		}
	}
}
