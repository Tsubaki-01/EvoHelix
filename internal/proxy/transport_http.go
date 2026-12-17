package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

var forwardedHeaders = []string{"Content-Type", "ETag", "Retry-After", "X-Tool-Version"}

func parseInvocation(r *http.Request, tool string, args json.RawMessage) (Invocation, error) {
	in := Invocation{
		Mode:      r.Header.Get("X-Replay-Mode"),
		Set:       r.Header.Get("X-Recording-Set"),
		Case:      r.Header.Get("X-Case-ID"),
		Source:    r.Header.Get("X-Source-Trace"),
		Execution: r.Header.Get("X-Execution-ID"),
		Tool:      tool,
		Args:      args,
	}
	if raw := r.Header.Get("X-Occurrence"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			return in, fmt.Errorf("%w: invalid X-Occurrence %q", ErrInvalidRequest, raw)
		}
		in.Occurrence = n
	}
	if raw := r.Header.Get("X-Business-Occurrence"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			return in, fmt.Errorf("%w: invalid X-Business-Occurrence %q", ErrInvalidRequest, raw)
		}
		in.BusinessOccurrence = &n
	}
	if in.Source == "" {
		in.Source = platform.TraceID(r.Context())
	}
	return in, nil
}

func writeProxyError(w http.ResponseWriter, err error) {
	code := http.StatusBadGateway
	switch {
	case errors.Is(err, ErrInvalidRequest):
		code = http.StatusBadRequest
	case errors.Is(err, storage.ErrExists):
		code = http.StatusConflict
	case errors.Is(err, storage.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, context.DeadlineExceeded):
		code = http.StatusGatewayTimeout
	}
	platform.WriteError(w, code, err.Error())
}

type httpTransport struct {
	service  *Service
	upstream string
	client   *http.Client
}

// HTTPHandler serves tool record/replay proxying and recording set sealing.
func HTTPHandler(service *Service, upstreamURL string, client *http.Client) http.Handler {
	if client == nil {
		client = platform.Client(30 * time.Second)
	}
	t := httpTransport{service: service, upstream: strings.TrimRight(upstreamURL, "/"), client: client}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v2/executions/", t.writes)
	mux.HandleFunc("POST /tools/{name}", t.call)
	mux.HandleFunc("POST /recordings/{set}/seal", t.seal)
	return mux
}

func (t httpTransport) live(ctx context.Context, in Invocation) (Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.upstream+"/tools/"+url.PathEscape(in.Tool), bytes.NewReader(in.Args))
	if err != nil {
		return Response{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return Response{}, err
	}

	out := Response{Status: resp.StatusCode, Body: body, Metadata: make(map[string]string)}
	for _, key := range forwardedHeaders {
		if v := resp.Header.Get(key); v != "" {
			out.Metadata[key] = v
		}
	}
	if !json.Valid(body) {
		encoded, err := json.Marshal(body)
		if err != nil {
			return Response{}, err
		}
		out.Body = encoded
		out.Metadata["body_encoding"] = "base64"
	}
	return out, nil
}

func (t httpTransport) writes(w http.ResponseWriter, r *http.Request) {
	executionID, ok := platform.TrimEscapedPath(r, "/v2/executions/", "/writes")
	if !ok {
		http.NotFound(w, r)
		return
	}
	if t.service.Audit == nil {
		platform.WriteJSON(w, http.StatusOK, []protocol.WriteIntent{})
		return
	}
	rows, err := t.service.Audit.Writes(r.Context(), executionID)
	if err != nil {
		writeProxyError(w, err)
		return
	}
	platform.WriteJSON(w, http.StatusOK, rows)
}

func (t httpTransport) call(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if _, ok := t.service.Policies().Get(name); !ok {
		http.NotFound(w, r)
		return
	}
	args, err := platform.ReadBodyLimit(w, r, platform.DefaultMaxBodyBytes)
	if err != nil {
		platform.WriteDecodeError(w, err, "failed to read tool arguments")
		return
	}
	in, err := parseInvocation(r, name, args)
	if err != nil {
		writeProxyError(w, err)
		return
	}
	resp, err := t.service.Call(r.Context(), in, t.live)
	if err != nil {
		writeProxyError(w, err)
		return
	}

	body := []byte(resp.Body)
	if resp.Metadata["body_encoding"] == "base64" {
		if err := json.Unmarshal(resp.Body, &body); err != nil {
			writeProxyError(w, err)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	for _, key := range forwardedHeaders {
		if v := resp.Metadata[key]; v != "" {
			w.Header().Set(key, v)
		}
	}
	w.Header().Set("X-Replay-Source", resp.Source)
	w.WriteHeader(resp.Status)
	_, _ = w.Write(body)
}

func (t httpTransport) seal(w http.ResponseWriter, r *http.Request) {
	if err := t.service.Seal(r.Context(), r.PathValue("set")); err != nil {
		writeProxyError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
