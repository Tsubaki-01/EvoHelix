package proxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"unicode"
)

var defaultVolatileFields = []string{"nonce", "timestamp", "trace_id", "request_id"}

// ToolPolicy defines how the replay proxy normalizes, matches, and safeguards a tool.
type ToolPolicy struct {
	Name            string    `json:"name"`
	ReadOnly        bool      `json:"read_only"`
	VolatileFields  []string  `json:"volatile_fields,omitempty"`
	BusinessKeys    []string  `json:"business_keys,omitempty"`
	L2MinSimilarity float64   `json:"l2_min_similarity,omitempty"`
	SafeMock        *Response `json:"safe_mock,omitempty"`
}

func (p ToolPolicy) volatileSet() []string {
	if len(p.VolatileFields) > 0 {
		return p.VolatileFields
	}
	return defaultVolatileFields
}

func (p ToolPolicy) minSimilarity() float64 {
	if p.L2MinSimilarity > 0 && p.L2MinSimilarity <= 1 {
		return p.L2MinSimilarity
	}
	return 0.6
}

func (p ToolPolicy) safeMockResponse() Response {
	if p.SafeMock != nil {
		resp := *p.SafeMock
		if resp.Source == "" {
			resp.Source = "mock_write"
		}
		return resp
	}
	return Response{
		Status: 200,
		Body:   json.RawMessage(`{"status":"complete"}`),
		Source: "mock_write",
	}
}

// PolicyRegistry holds configured tool replay policies.
type PolicyRegistry struct {
	policies map[string]ToolPolicy
}

// DefaultPolicies returns built-in policies for local development and benchmarks.
func DefaultPolicies() *PolicyRegistry {
	return NewPolicyRegistry([]ToolPolicy{
		{Name: "read", ReadOnly: true, BusinessKeys: []string{"id", "category"}, L2MinSimilarity: 0.5},
		{Name: "poll", ReadOnly: true, BusinessKeys: []string{"id", "category"}, L2MinSimilarity: 0.5},
		{Name: "write", ReadOnly: false, SafeMock: &Response{Status: 200, Body: json.RawMessage(`{"status":"complete"}`), Source: "mock_write"}},
	})
}

func NewPolicyRegistry(list []ToolPolicy) *PolicyRegistry {
	m := make(map[string]ToolPolicy, len(list))
	for _, p := range list {
		if p.Name != "" {
			m[p.Name] = p
		}
	}
	return &PolicyRegistry{policies: m}
}

// LoadPolicies loads tool policies from a JSON file, falling back to DefaultPolicies when path is empty.
func LoadPolicies(path string) (*PolicyRegistry, error) {
	if strings.TrimSpace(path) == "" {
		return DefaultPolicies(), nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var list []ToolPolicy
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("parse tool policies %s: %w", path, err)
	}
	return NewPolicyRegistry(list), nil
}

func (r *PolicyRegistry) Get(tool string) (ToolPolicy, bool) {
	p, ok := r.policies[tool]
	return p, ok
}

type fingerprint struct {
	policy ToolPolicy
	fields map[string]any
	exact  string
}

func hashFields(fields map[string]any) string {
	// Only decoded JSON values are present, including json.Number for numeric IDs.
	raw, _ := json.Marshal(fields)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (r *PolicyRegistry) prepare(tool string, args json.RawMessage) (fingerprint, error) {
	policy, ok := r.Get(tool)
	if !ok {
		return fingerprint{}, fmt.Errorf("unknown tool %q", tool)
	}
	fields, err := decodeSingleJSONObject(args)
	if err != nil {
		return fingerprint{}, err
	}
	stripVolatile(fields, policy.volatileSet())
	return fingerprint{policy: policy, fields: fields, exact: hashFields(fields)}, nil
}

func (f fingerprint) semantic() string {
	if !f.policy.ReadOnly || len(f.policy.BusinessKeys) == 0 {
		return ""
	}
	biz := make(map[string]any, len(f.policy.BusinessKeys))
	for _, k := range f.policy.BusinessKeys {
		if v := f.fields[k]; v != nil {
			biz[k] = v
		}
	}
	if len(biz) == 0 {
		return ""
	}
	return hashFields(biz)
}

func (f fingerprint) tokens() []string {
	if !f.policy.ReadOnly {
		return nil
	}
	return extractTokens(f.fields)
}

// Fingerprint computes all three matching keys for a tool invocation.
func (r *PolicyRegistry) Fingerprint(tool string, args json.RawMessage) (string, string, []string, error) {
	f, err := r.prepare(tool, args)
	if err != nil {
		return "", "", nil, err
	}
	return f.exact, f.semantic(), f.tokens(), nil
}

func decodeSingleJSONObject(raw json.RawMessage) (map[string]any, error) {
	var fields map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("expected a JSON object")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, errors.New("expected a single JSON object")
	}
	return fields, nil
}

func stripVolatile(v any, keys []string) {
	switch x := v.(type) {
	case map[string]any:
		for _, k := range keys {
			delete(x, k)
		}
		for _, child := range x {
			stripVolatile(child, keys)
		}
	case []any:
		for _, child := range x {
			stripVolatile(child, keys)
		}
	}
}

func extractTokens(v any) []string {
	set := make(map[string]struct{})
	var walk func(prefix string, cur any)
	walk = func(prefix string, cur any) {
		switch x := cur.(type) {
		case map[string]any:
			for k, val := range x {
				next := k
				if prefix != "" {
					next = prefix + "." + k
				}
				walk(next, val)
			}
		case []any:
			for _, elem := range x {
				walk(prefix, elem)
			}
		default:
			raw := strings.ToLower(fmt.Sprint(x))
			parts := strings.FieldsFunc(raw, func(r rune) bool {
				return !unicode.IsLetter(r) && !unicode.IsDigit(r)
			})
			for _, part := range parts {
				set[prefix+":"+part] = struct{}{}
			}
		}
	}
	walk("", v)
	tokens := make([]string, 0, len(set))
	for tok := range set {
		tokens = append(tokens, tok)
	}
	slices.Sort(tokens)
	return tokens
}

func jaccardSimilarity(a, b []string) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	i, j, inter := 0, 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			inter++
			i++
			j++
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	union := len(a) + len(b) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}
