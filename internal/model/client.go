package model

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

type ToolFunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function ToolFunctionCall `json:"function"`
}

type Message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	Name       string     `json:"name,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
}

type Request struct {
	ResponseFormat map[string]any  `json:"response_format,omitempty"`
	Model          string          `json:"model"`
	Messages       []Message       `json:"messages"`
	Stream         bool            `json:"stream,omitempty"`
	MaxTokens      int             `json:"max_tokens,omitempty"`
	Tools          json.RawMessage `json:"tools,omitempty"`
	ToolChoice     json.RawMessage `json:"tool_choice,omitempty"`
	Temperature    *float64        `json:"temperature,omitempty"`
	StreamOptions  json.RawMessage `json:"stream_options,omitempty"`
}

type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type Completion struct {
	Model        string     `json:"model"`
	Content      string     `json:"content"`
	Usage        Usage      `json:"usage"`
	ToolCalls    []ToolCall `json:"tool_calls,omitempty"`
	FinishReason string     `json:"finish_reason,omitempty"`
}

const (
	DefaultMaxTokens = 64
	MaxOutputTokens  = 4096
)

func countTokens(s string) int { return (utf8.RuneCountInString(s) + 3) / 4 }

func promptTokens(messages []Message) int {
	n := 0
	for _, m := range messages {
		n += 1 + countTokens(m.Content)
		for _, call := range m.ToolCalls {
			n += countTokens(call.Function.Name) + countTokens(call.Function.Arguments)
		}
	}
	return n
}

func maxOutput(n int) int {
	if n == 0 {
		return DefaultMaxTokens
	}
	return n
}

// ReserveTokens is the admission cost in the Mock and Model Consumer.
func ReserveTokens(req Request) int {
	return promptTokens(req.Messages) + countTokens(string(req.Tools)) + maxOutput(req.MaxTokens)
}

type Client struct {
	UpstreamModel string
	BaseURL       string
	APIKey        string
	HTTP          *http.Client
}

var defaultHTTPClient = sync.OnceValue(func() *http.Client { return platform.Client(0) })

type HTTPError struct {
	Status     int
	Code       string
	Message    string
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("model HTTP %d (%s): %s", e.Status, e.Code, e.Message)
}

// Do returns a successful HTTP response whose Body the caller must close.
func (c Client) Do(ctx context.Context, req Request) (*http.Response, error) {
	if c.UpstreamModel != "" {
		req.Model = c.UpstreamModel
	}
	return c.post(ctx, "/chat/completions", req)
}

func (c Client) post(ctx context.Context, path string, payload any) (*http.Response, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+path, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		r.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	client := c.HTTP
	if client == nil {
		client = defaultHTTPClient()
	}
	res, err := client.Do(r)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return res, nil
	}
	defer res.Body.Close()
	var detail struct {
		Error struct {
			Code    string
			Message string
		}
	}
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	_ = json.Unmarshal(raw, &detail)
	if detail.Error.Message == "" {
		detail.Error.Message = strings.TrimSpace(string(raw))
	}
	retry := res.Header.Get("Retry-After")
	var after time.Duration
	if secs, err := strconv.Atoi(retry); err == nil {
		after = time.Duration(secs) * time.Second
	} else if at, err := http.ParseTime(retry); err == nil {
		after = max(time.Until(at), 0)
	}
	return nil, &HTTPError{Status: res.StatusCode, Code: detail.Error.Code, Message: detail.Error.Message, RetryAfter: after}
}

func (c Client) Complete(ctx context.Context, req Request) (Completion, error) {
	req.Stream = false
	res, err := c.Do(ctx, req)
	if err != nil {
		return Completion{}, err
	}
	defer res.Body.Close()
	var body struct {
		Model   string
		Choices []struct {
			Message      Message
			FinishReason string `json:"finish_reason"`
		}
		Usage Usage
	}
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return Completion{}, err
	}
	if err = json.Unmarshal(raw, &body); err != nil {
		return Completion{}, err
	}
	if len(body.Choices) == 0 {
		return Completion{}, fmt.Errorf("model returned no choices")
	}
	choice := body.Choices[0]
	return Completion{
		Model: body.Model, Content: choice.Message.Content, Usage: body.Usage,
		ToolCalls: choice.Message.ToolCalls, FinishReason: choice.FinishReason,
	}, nil
}

const MaxEmbeddingBatch = 128

type EmbeddingRequest struct {
	Model string   `json:"model"`
	Input []string `json:"input"`
}

func (req *EmbeddingRequest) UnmarshalJSON(data []byte) error {
	var raw struct {
		Model string
		Input json.RawMessage
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	req.Model = raw.Model
	if len(raw.Input) > 0 && raw.Input[0] == '"' {
		var single string
		if err := json.Unmarshal(raw.Input, &single); err != nil {
			return err
		}
		req.Input = []string{single}
		return nil
	}
	return json.Unmarshal(raw.Input, &req.Input)
}

type EmbeddingData struct {
	Object    string    `json:"object,omitempty"`
	Index     int       `json:"index"`
	Embedding []float64 `json:"embedding"`
}
type EmbeddingResponse struct {
	Object string          `json:"object,omitempty"`
	Model  string          `json:"model"`
	Data   []EmbeddingData `json:"data"`
	Usage  Usage           `json:"usage"`
}

func ReserveEmbeddingTokens(inputs []string) int {
	total := 0
	for _, s := range inputs {
		total += max(1, countTokens(s))
	}
	return total
}

func (c Client) Embed(ctx context.Context, req EmbeddingRequest) (EmbeddingResponse, error) {
	if c.UpstreamModel != "" {
		req.Model = c.UpstreamModel
	}
	res, err := c.post(ctx, "/embeddings", req)
	if err != nil {
		return EmbeddingResponse{}, err
	}
	defer res.Body.Close()
	var out EmbeddingResponse
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return EmbeddingResponse{}, err
	}
	if len(out.Data) != len(req.Input) {
		return EmbeddingResponse{}, fmt.Errorf("got %d embeddings for %d inputs", len(out.Data), len(req.Input))
	}
	slices.SortFunc(out.Data, func(a, b EmbeddingData) int { return cmp.Compare(a.Index, b.Index) })
	for i, d := range out.Data {
		if d.Index != i {
			return EmbeddingResponse{}, fmt.Errorf("embedding index %d, expected %d", d.Index, i)
		}
	}
	return out, nil
}
