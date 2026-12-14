package mockagent

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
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
	mux.HandleFunc("POST /v1/agent", a.online)
	return mux
}

func callTool(ctx context.Context, client *http.Client, base string, call protocol.ToolCall, occurrence int) (protocol.InvokeStep, string, error) {
	start := time.Now()
	step := protocol.InvokeStep{Kind: "tool", Tool: call.Name}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/tools/"+url.PathEscape(call.Name), bytes.NewReader(call.Args))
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
	body, err := io.ReadAll(io.LimitReader(resp.Body, platform.DefaultMaxBodyBytes))
	step.DurationMS = time.Since(start).Milliseconds()
	step.Status = resp.StatusCode
	step.ReplaySource = resp.Header.Get("X-Replay-Source")
	if step.Status >= 400 {
		step.Error = resp.Status
	}
	return step, string(body), err
}

func callTools(ctx context.Context, client *http.Client, base string, calls []protocol.ToolCall, out *protocol.InvokeResponse) error {
	occurrences := make(map[string]int)
	for _, call := range calls {
		key := call.Name + "\x00" + string(call.Args)
		step, body, err := callTool(ctx, client, base, call, occurrences[key])
		if err != nil {
			return err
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
		out.Artifacts.Messages = append(out.Artifacts.Messages, model.Message{Role: "user", Content: call.Name + " result: " + body})
	}
	return nil
}

func (a Agent) serve(w http.ResponseWriter, r *http.Request) {
	var req protocol.InvokeRequest
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, "invalid invocation")
		return
	}
	var payload protocol.AgentConfigPayload
	if len(req.ConfigPayload) > 0 {
		var err error
		payload, err = protocol.DecodeAgentConfig(protocol.ConfigEnvelope{Model: req.ConfigModel, Payload: req.ConfigPayload})
		if err != nil {
			platform.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	a.Model.HTTP = platform.WithHeaders(a.Model.HTTP, req.InjectHeaders)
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
	out.Artifacts.Messages = messages
	if err := callTools(r.Context(), a.Model.HTTP, toolBase, req.Tools, &out); err != nil {
		platform.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	out.Artifacts.Messages = append(out.Artifacts.Messages, model.Message{Role: "user", Content: req.Input})
	comp, err := a.Model.Complete(r.Context(), model.Request{
		Model: cmp.Or(req.ConfigModel, "gpt4o"), Messages: out.Artifacts.Messages, MaxTokens: payload.MaxTokens, Temperature: payload.Temperature,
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
