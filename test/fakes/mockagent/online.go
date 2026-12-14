package mockagent

import (
	"bufio"
	"cmp"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func (a Agent) online(w http.ResponseWriter, r *http.Request) {
	var in struct {
		SessionID string              `json:"session_id"`
		Input     string              `json:"input"`
		Messages  []model.Message     `json:"messages"`
		Model     string              `json:"model"`
		Stream    bool                `json:"stream"`
		Tools     []protocol.ToolCall `json:"tools"`
	}
	if err := platform.DecodeJSON(r, &in); err != nil || (in.Input == "" && len(in.Messages) == 0) {
		platform.WriteDecodeError(w, err, "input or messages required")
		return
	}
	var out protocol.InvokeResponse
	if len(in.Tools) > 0 {
		base := a.ToolBase
		if r.Header.Get("X-Replay-Mode") != "" {
			base = a.ProxyBase
		}
		headers := map[string]string{}
		for _, name := range []string{"X-Replay-Mode", "X-Recording-Set", "X-Case-ID", "X-Source-Trace", "X-Execution-ID"} {
			if value := r.Header.Get(name); value != "" {
				headers[name] = value
			}
		}
		out.Sources = make(map[string]int)
		if err := callTools(r.Context(), platform.WithHeaders(a.Model.HTTP, headers), strings.TrimRight(base, "/"), in.Tools, &out); err != nil {
			platform.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
	}
	w.Header().Set("X-Tool-Calls", strconv.Itoa(out.ToolCalls))
	w.Header().Set("X-Tool-Errors", strconv.Itoa(out.ToolErrors))
	if out.ToolErrors > 0 {
		w.Header().Set("X-Error-Type", "tool_error")
		for _, step := range out.Artifacts.Steps {
			if step.Error != "" {
				w.Header().Set("X-Error-Tool", step.Tool)
				break
			}
		}
	}
	messages := append(out.Artifacts.Messages, in.Messages...)
	if in.Input != "" {
		messages = append(messages, model.Message{Role: "user", Content: in.Input})
	}
	resp, err := a.Model.Do(r.Context(), model.Request{
		Model: cmp.Or(r.Header.Get("X-Config-Model"), in.Model, "gpt4o"), Messages: messages, Stream: in.Stream,
	})
	if err != nil {
		status := http.StatusBadGateway
		var failure *model.HTTPError
		if errors.As(err, &failure) {
			status = failure.Status
		}
		platform.WriteError(w, status, err.Error())
		return
	}
	defer resp.Body.Close()
	if !in.Stream {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.Copy(w, resp.Body)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	ctrl := http.NewResponseController(w)
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			if _, writeErr := w.Write(line); writeErr != nil {
				return
			}
			if ctrl.Flush() != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
