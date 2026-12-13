package mockagent

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type Agent struct {
	Model     model.Client
	ToolBase  string
	ProxyBase string
}

type toolRecord struct {
	Name           string `json:"name"`
	Status         int    `json:"status"`
	ErrorType      string `json:"error_type,omitempty"`
	OriginalLength int    `json:"original_length"`
}

var toolClient = platform.Client(20 * time.Second)

func (a Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/agent", a.serve)
	return mux
}

func (a Agent) callTool(r *http.Request, call protocol.ToolCall, occurrence int) (int, string, error) {
	base := a.ToolBase
	if r.Header.Get("X-Replay-Mode") != "" {
		base = a.ProxyBase
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, strings.TrimRight(base, "/")+"/tools/"+call.Name, bytes.NewReader(call.Args))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	for _, key := range []string{"X-Replay-Mode", "X-Recording-Set", "X-Execution-ID"} {
		if v := r.Header.Get(key); v != "" {
			req.Header.Set(key, v)
		}
	}
	trace := cmp.Or(r.Header.Get("X-Source-Trace"), platform.TraceID(r.Context()))
	req.Header.Set("X-Source-Trace", trace)
	req.Header.Set("X-Case-ID", cmp.Or(r.Header.Get("X-Case-ID"), trace))
	req.Header.Set("X-Occurrence", cmp.Or(r.Header.Get("X-Occurrence"), strconv.Itoa(occurrence)))
	resp, err := toolClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

func (a Agent) serve(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Input     string              `json:"input"`
		Tools     []protocol.ToolCall `json:"tools"`
		History   []model.Message     `json:"history"`
		Messages  []model.Message     `json:"messages"`
		Model     string              `json:"model"`
		Stream    bool                `json:"stream"`
		MaxTokens int                 `json:"max_tokens"`
	}
	if platform.DecodeJSON(r, &in) != nil || (in.Input == "" && len(in.Messages) == 0) {
		platform.WriteError(w, 400, "input or messages required")
		return
	}
	var payload protocol.AgentConfigPayload
	if encoded := r.Header.Get("X-Config-Payload"); encoded != "" {
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || json.Unmarshal(raw, &payload) != nil {
			platform.WriteError(w, 400, "invalid config payload")
			return
		}
	}
	if in.Input == "" {
		last := len(in.Messages) - 1
		in.Input = in.Messages[last].Content
		in.History = in.Messages[:last]
	}

	var failures int
	records := make([]toolRecord, 0, len(in.Tools))
	occurrences := make(map[string]int)
	for _, call := range in.Tools {
		key := call.Name + "\x00" + string(call.Args)
		status, body, err := a.callTool(r, call, occurrences[key])
		occurrences[key]++
		rec := toolRecord{Name: call.Name, Status: status, OriginalLength: len(body)}
		if err != nil || status >= 400 {
			rec.ErrorType = "tool_error"
			if errors.Is(err, context.DeadlineExceeded) {
				rec.ErrorType = "tool_timeout"
			}
			if failures == 0 {
				w.Header().Set("X-Error-Type", rec.ErrorType)
				w.Header().Set("X-Error-Tool", call.Name)
			}
			failures++
			if err != nil {
				body = err.Error()
			}
		}
		records = append(records, rec)
		in.History = append(in.History, model.Message{Role: "user", Content: call.Name + " result: " + body})
	}
	w.Header().Set("X-Tool-Calls", strconv.Itoa(len(records)))
	w.Header().Set("X-Tool-Errors", strconv.Itoa(failures))
	if len(records) > 0 {
		raw, _ := json.Marshal(records)
		w.Header().Set("X-Tool-Records", base64.StdEncoding.EncodeToString(raw))
	}
	resp, err := a.Model.Do(r.Context(), model.Request{
		Model:     cmp.Or(r.Header.Get("X-Config-Model"), in.Model, "gpt4o"),
		Messages:  protocol.BuildMessages(payload, in.Input, in.History),
		MaxTokens: cmp.Or(in.MaxTokens, payload.MaxTokens),
		Stream:    in.Stream,
	})
	if err != nil {
		code := http.StatusBadGateway
		var modelErr *model.HTTPError
		if errors.As(err, &modelErr) {
			code = modelErr.Status
		}
		w.Header().Set("X-Error-Type", "model_error")
		platform.WriteError(w, code, err.Error())
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	if !in.Stream {
		_, _ = io.Copy(w, resp.Body)
		return
	}
	ctrl := http.NewResponseController(w)
	buf := make([]byte, 16<<10)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil || ctrl.Flush() != nil {
				return
			}
		}
		if readErr != nil {
			return
		}
	}
}
