package sandbox

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	v1 "k8s.io/api/core/v1"
)

const SandboxTokenHeader = "X-EvoHelix-Sandbox-Token"
const sessionPrefix = "/v2/sandbox/sessions/"

type SessionRouter struct {
	pool         *Pool
	advertiseURL string
	mu           sync.Mutex
	sessions     map[string]*Session
}

type Session struct {
	router             *SessionRouter
	id, execURL, token string
	pod                *v1.Pod
	ctx                context.Context
	cancel             context.CancelFunc
	mu                 sync.Mutex
	execCount          atomic.Int64
	once               sync.Once
	waitDeleted        chan struct{}
}

func NewSessionRouter(pool *Pool, advertiseURL string) *SessionRouter {
	return &SessionRouter{pool: pool, advertiseURL: strings.TrimRight(advertiseURL, "/"), sessions: make(map[string]*Session)}
}

func (s *Session) ExecURL() string  { return s.execURL }
func (s *Session) Token() string    { return s.token }
func (s *Session) ExecCount() int64 { return s.execCount.Load() }

func (r *SessionRouter) Start(ctx context.Context, spec protocol.SandboxExecSpec) (*Session, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	tags := map[string]string{}
	maps.Copy(tags, spec.LeaseTags)
	tags["evohelix.io/role"] = "explore"
	spec.LeaseTags = tags
	spec.OverlayFiles = nil
	seconds := r.pool.maxTimeoutSeconds()
	if spec.TimeoutSeconds > 0 {
		seconds = min(seconds, spec.TimeoutSeconds)
	}
	sessionCtx, cancel := context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
	until, _ := sessionCtx.Deadline()
	pod, _, _, err := r.pool.leasePod(sessionCtx, spec, until)
	if err != nil {
		cancel()
		return nil, err
	}
	s := &Session{
		router: r, id: spec.ExecutionID, pod: pod,
		token: hex.EncodeToString(key[:]),
		ctx:   sessionCtx, cancel: cancel, waitDeleted: make(chan struct{}),
		execURL: r.advertiseURL + sessionPrefix + url.PathEscape(spec.ExecutionID) + "/exec",
	}
	payload, _ := json.Marshal(map[string]map[string]string{"files": SanitizeFiles(spec.Files, spec.ProtectedPaths)})
	_, _, err = r.pool.execRaw(sessionCtx, pod, sessionCommand("init"), payload, execOutputLimit)
	if err == nil {
		r.mu.Lock()
		switch {
		case sessionCtx.Err() != nil:
			err = sessionCtx.Err()
		case r.sessions[s.id] != nil:
			err = errors.New("sandbox session already active")
		default:
			r.sessions[s.id] = s
		}
		r.mu.Unlock()
	}
	if err != nil {
		cancel()
		r.pool.releasePod(ctx, pod, 5*time.Second)
		return nil, err
	}
	context.AfterFunc(sessionCtx, s.Close)
	return s, nil
}

func sessionCommand(mode string) []string {
	return []string{"python", "/opt/evohelix/run.py", "--mode", mode}
}

func (s *Session) Close() {
	s.once.Do(func() {
		r := s.router
		r.mu.Lock()
		delete(r.sessions, s.id)
		r.mu.Unlock()
		s.cancel()
		go func() {
			defer close(s.waitDeleted)
			r.pool.releasePod(s.ctx, s.pod, 5*time.Second)
		}()
	})
}

func (r *SessionRouter) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+sessionPrefix, func(w http.ResponseWriter, req *http.Request) {
		id, ok := platform.TrimEscapedPath(req, sessionPrefix, "/exec")
		r.mu.Lock()
		s := r.sessions[id]
		r.mu.Unlock()
		if !ok || s == nil || s.ctx.Err() != nil {
			http.NotFound(w, req)
			return
		}
		if subtle.ConstantTimeCompare([]byte(req.Header.Get(SandboxTokenHeader)), []byte(s.token)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body protocol.SandboxSessionExecRequest
		if platform.DecodeJSON(req, &body) != nil || len(body.Command) == 0 {
			http.Error(w, "command required", 400)
			return
		}
		res, err := s.exec(body)
		if err != nil {
			if s.ctx.Err() != nil {
				http.NotFound(w, req)
				return
			}
			http.Error(w, "sandbox exec failed", 500)
			return
		}
		platform.WriteJSON(w, http.StatusOK, res)
	})
	return mux
}

func (s *Session) exec(req protocol.SandboxSessionExecRequest) (protocol.SandboxSessionExecResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var res protocol.SandboxSessionExecResponse
	if err := s.ctx.Err(); err != nil {
		return res, err
	}
	if req.TimeoutSeconds <= 0 {
		req.TimeoutSeconds = 30
	}
	deadline, _ := s.ctx.Deadline()
	seconds := min(float64(min(req.TimeoutSeconds, 120)), time.Until(deadline).Seconds())
	if seconds <= 0 {
		return res, context.DeadlineExceeded
	}
	payload, _ := json.Marshal(map[string]any{"command": req.Command, "seconds": seconds})
	s.execCount.Add(1)
	out, _, err := s.router.pool.execRaw(s.ctx, s.pod, sessionCommand("exec"), payload, 2*execOutputLimit)
	if err != nil {
		return res, err
	}
	err = json.Unmarshal(out, &res)
	return res, err
}

func (s *Session) Export(ctx context.Context) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	// JSON control characters may expand to six bytes per input byte.
	out, _, err := s.router.pool.execRaw(ctx, s.pod, sessionCommand("export"), nil, 50<<20)
	if err != nil {
		return nil, err
	}
	var result struct {
		Files map[string]string `json:"files"`
	}
	if err := json.Unmarshal(out, &result); err != nil {
		return nil, err
	}
	return result.Files, nil
}
