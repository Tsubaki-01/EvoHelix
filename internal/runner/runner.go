// Package runner invokes target agents and keeps long-running work leased.
package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type TargetAgent interface {
	Invoke(context.Context, protocol.InvokeRequest) (protocol.InvokeResponse, error)
}

type HTTPRunner struct {
	Endpoint string
	HTTP     *http.Client
}

func (r HTTPRunner) Invoke(ctx context.Context, req protocol.InvokeRequest) (protocol.InvokeResponse, error) {
	var out protocol.InvokeResponse
	if req.Budget.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.Budget.TimeoutSeconds)*time.Second)
		defer cancel()
	}
	body, err := json.Marshal(req)
	if err != nil {
		return out, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(r.Endpoint, "/")+"/v1/invoke", bytes.NewReader(body))
	if err != nil {
		return out, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := r.HTTP
	if client == nil {
		client = platform.Client(0)
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	const maxBody = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return out, err
	}
	if len(raw) > maxBody {
		return out, errors.New("invoke response body too large (limit 16 MiB)")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return out, fmt.Errorf("invoke HTTP %d: %s", resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, err
	}
	if out.Status == "" {
		return out, errors.New("invoke response missing status")
	}
	return out, nil
}

type LeaseRenewer func(context.Context) (bool, error)

// RunWithLease cancels work on ownership loss and joins the renewal loop before returning.
func RunWithLease(ctx context.Context, interval time.Duration, renew LeaseRenewer, fn func(context.Context) error) (bool, error) {
	if renew == nil {
		return false, fn(ctx)
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	workCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var lost bool
	var renewErr error
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-workCtx.Done():
				return
			case <-ticker.C:
				ok, err := renew(workCtx)
				if err != nil || !ok {
					lost = err == nil
					if workCtx.Err() == nil {
						renewErr = err
					}
					cancel()
					return
				}
			}
		}
	}()
	err := fn(workCtx)
	cancel()
	<-done
	if renewErr != nil {
		return false, renewErr
	}
	return lost, err
}
