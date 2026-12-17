package mockllm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

func chat(h http.Handler, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
	return w
}

func TestChatCompletions(t *testing.T) {
	h := New(map[string]model.Limits{"test": {RPM: 60, TPM: 6000}}).Handler()
	for _, tc := range []struct{ system, input, want string }{
		{"", "hello", "hello"},
		{"EVOHELIX_JUDGE: match", `{"answer":"green tea","expected":"tea"}`, `{"score":1}`},
		{"EVOHELIX_JUDGE: match", `{"answer":"coffee","expected":"tea"}`, `{"score":0}`},
		{"EVOHELIX_JUDGE: match", `{"output":"green tea","expected":"tea"}`, `{"score":1}`},
		{"EVOHELIX_JUDGE: match", `{"output":"coffee","answer":"tea","expected":"tea"}`, `{"score":0}`},
	} {
		req := model.Request{Model: "test", Messages: []model.Message{
			{Role: "system", Content: tc.system},
			{Role: "user", Content: tc.input},
		}}
		body, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		w := chat(h, string(body))
		var got struct {
			Choices []struct{ Message model.Message }
			Usage   model.Usage
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || len(got.Choices) != 1 {
			t.Fatalf("chat: %d %s", w.Code, w.Body)
		}
		if !reflect.DeepEqual(got.Choices[0].Message, model.Message{Role: "assistant", Content: tc.want}) ||
			got.Usage.PromptTokens != model.ReserveTokens(req)-model.DefaultMaxTokens {
			t.Fatalf("input %q: %s", tc.input, w.Body)
		}
	}
}

func TestChatStream(t *testing.T) {
	h := New(map[string]model.Limits{"test": {RPM: 60, TPM: 6000}}).Handler()
	w := chat(h, `{"model":"test","messages":[{"role":"user","content":"abcdef"}],"stream":true}`)
	frames := strings.Split(strings.TrimSpace(w.Body.String()), "\n\n")
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/event-stream" || len(frames) != 5 {
		t.Fatalf("stream: %d %s", w.Code, w.Body)
	}
	for i, want := range []string{"ab", "cd", "ef"} {
		if !strings.HasPrefix(frames[i], "data: ") || !strings.Contains(frames[i], `"content":"`+want+`"`) {
			t.Fatalf("chunk %d: %s", i, frames[i])
		}
	}
	if !strings.Contains(frames[3], `"finish_reason":"stop"`) || !strings.Contains(frames[3], `"total_tokens":5`) || frames[4] != "data: [DONE]" {
		t.Fatalf("stream ending: %v", frames[3:])
	}
}

func TestChatRateLimit(t *testing.T) {
	const body = `{"model":"test","messages":[{"role":"user","content":"hello"}],"max_tokens":1}`
	for _, limits := range []model.Limits{{RPM: 1, TPM: 6000}, {RPM: 60, TPM: 4}} {
		h := New(map[string]model.Limits{"test": limits}).Handler()
		if w := chat(h, body); w.Code != http.StatusOK {
			t.Fatalf("first call: %d %s", w.Code, w.Body)
		}
		w := chat(h, body)
		if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), `"code":"rate_limit"`) {
			t.Fatalf("limits %+v: %d %s", limits, w.Code, w.Body)
		}
	}
}

func TestEmbeddingVectors(t *testing.T) {
	m := New(map[string]model.Limits{"test": {RPM: 1, TPM: 6000}})
	srv := httptest.NewServer(m.Handler())
	defer srv.Close()
	client := model.Client{BaseURL: srv.URL + "/v1"}
	const a = "please return the latest shipment tracking number for my online purchase"
	req := model.EmbeddingRequest{Model: "test", Input: []string{a, strings.ToUpper(a), a + "!", "winter forest snow and pine trees", "\u732b"}}
	res, err := client.Embed(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	dot := func(i, j int) float64 {
		var sum float64
		for k, x := range res.Data[i].Embedding {
			sum += x * res.Data[j].Embedding[k]
		}
		return sum
	}
	for i, v := range res.Data {
		if len(v.Embedding) != 64 || dot(i, i) < .999999 || dot(i, i) > 1.000001 {
			t.Fatal(i, v)
		}
	}
	if !reflect.DeepEqual(res.Data[0].Embedding, res.Data[1].Embedding) || dot(0, 2) < .9 || dot(0, 3) > .35 {
		t.Fatal(dot(0, 2), dot(0, 3))
	}
	if _, err = client.Embed(context.Background(), req); err == nil || err.(*model.HTTPError).Status != 429 {
		t.Fatal(err)
	}
}
