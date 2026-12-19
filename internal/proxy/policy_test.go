package proxy

import (
	"encoding/json"
	"os"
	"testing"
)

func testPolicies() *PolicyRegistry {
	return NewPolicyRegistry([]ToolPolicy{
		{Name: "read", ReadOnly: true, BusinessKeys: []string{"id", "category"}, L2MinSimilarity: 0.5},
		{Name: "poll", ReadOnly: true, BusinessKeys: []string{"id", "category"}, L2MinSimilarity: 0.5},
		{Name: "write", ReadOnly: false, SafeMock: &Response{Status: 200, Body: json.RawMessage(`{"status":"complete"}`), Source: "mock_write"}},
	})
}

func TestLoadPolicies(t *testing.T) {
	if _, err := LoadPolicies(" "); err == nil {
		t.Fatal("accepted empty path")
	}
	p := t.TempDir() + "/tools.json"
	for _, raw := range []string{"[]", `[{"name":" "}]`, `[{"name":"a"},{"name":"a"}]`} {
		if err := os.WriteFile(p, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadPolicies(p); err == nil {
			t.Error(raw)
		}
	}
	for file, name := range map[string]string{"local": "read", "example": "get_order"} {
		r, err := LoadPolicies("../../deploy/config/tools." + file + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if policy, ok := r.Get(name); !ok || !policy.ReadOnly {
			t.Fatal(policy)
		}
	}
}
