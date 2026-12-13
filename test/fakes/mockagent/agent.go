package mockagent

import (
	"bytes"
	"cmp"
	"context"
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

func (a Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/invoke", a.serve)
	return mux
}

// Keep execution headers local to the invocation, including calls through model.Client.
type headerTransport struct {
	http.RoundTripper
	headers map[string]string
}

func (t headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	for name, value := range t.headers {
		req.Header.Set(name, value)
	}
	return t.RoundTripper.RoundTrip(req)
}

func callTool(ctx context.Context, client *http.Client, base string, call protocol.ToolCall, occurrence int) (protocol.InvokeStep, string, error) {
	start := time.Now()
	step := protocol.InvokeStep{Kind: "tool", Tool: call.Name}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/tools/"+call.Name, bytes.NewReader(call.Args))
	if err != nil {
		return step, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Occurrence", strconv.Itoa(occurrence))
	resp, err := client.Do(req)
	if err != nil {
		return step, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	step.DurationMS = time.Since(start).Milliseconds()
	step.Status = resp.StatusCode
	step.ReplaySource = resp.Header.Get("X-Replay-Source")
	if step.Status >= 400 {
		step.Error = resp.Status
	}
	return step, string(body), err
}

func (a Agent) serve(w http.ResponseWriter, r *http.Request) {
	var req protocol.InvokeRequest
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, "invalid invocation")
		return
	}
	var payload protocol.AgentConfigPayload
	if len(req.ConfigPayload) > 0 {
		if err := json.Unmarshal(req.ConfigPayload, &payload); err != nil {
			platform.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	client := *cmp.Or(a.Model.HTTP, http.DefaultClient)
	client.Transport = headerTransport{cmp.Or(client.Transport, http.DefaultTransport), req.InjectHeaders}
	a.Model.HTTP = &client
	if base := strings.TrimRight(req.Endpoints.LLMBaseURL, "/"); base != "" {
		a.Model.BaseURL = strings.TrimSuffix(base, "/v1") + "/v1"
	}

	out := protocol.InvokeResponse{Status: "ok", Sources: make(map[string]int)}
	var messages []model.Message
	if payload.System != "" {
		messages = append(messages, model.Message{Role: "system", Content: payload.System})
	}
	messages = append(messages, req.PrefixHistory...)
	toolBase := strings.TrimRight(cmp.Or(req.Endpoints.ToolProxyURL, a.ProxyBase, a.ToolBase), "/")
	occurrences := make(map[string]int)
	for _, call := range req.Tools {
		key := call.Name + "\x00" + string(call.Args)
		step, body, err := callTool(r.Context(), &client, toolBase, call, occurrences[key])
		if err != nil {
			platform.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		occurrences[key]++
		out.ToolCalls++
		if step.Error != "" {
			out.ToolErrors++
		}
		if step.ReplaySource != "" {
			out.Sources[step.ReplaySource]++
		}
		out.Artifacts.Steps = append(out.Artifacts.Steps, step)
		messages = append(messages, model.Message{Role: "user", Content: call.Name + " result: " + body})
	}
	messages = append(messages, model.Message{Role: "user", Content: req.Input})
	out.Artifacts.Messages = messages
	comp, err := a.Model.Complete(r.Context(), model.Request{
		Model: cmp.Or(req.ConfigModel, "gpt4o"), Messages: messages, MaxTokens: payload.MaxTokens, Temperature: payload.Temperature,
	})
	if err != nil {
		var modelErr *model.HTTPError
		if !errors.As(err, &modelErr) || modelErr.Code != "budget_exceeded" {
			platform.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		out.Status, out.Error = "budget_exceeded", modelErr.Message
	} else {
		out.Output = comp.Content
	}
	platform.WriteJSON(w, http.StatusOK, out)
}
