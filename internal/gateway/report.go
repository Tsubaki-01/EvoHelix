package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/google/uuid"
)

// ReportLoop sends completed 1-second buckets to canary-controller for fast-path circuit breaking.
func (g *Gateway) ReportLoop(ctx context.Context, controllerURL, instanceID string) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	g.reportLoop(ctx, controllerURL, instanceID, ticker.C)
}

func (g *Gateway) reportLoop(ctx context.Context, controllerURL, instanceID string, ticks <-chan time.Time) {
	client := &http.Client{Timeout: 900 * time.Millisecond}
	endpoint := strings.TrimRight(controllerURL, "/") + "/gateway-seconds"
	incarnation := uuid.NewString()

	var lastReported int64
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticks:
			sec := now.Unix() - 1
			if sec <= lastReported {
				continue
			}
			snap := g.Router.Current()
			if snap == nil {
				continue
			}
			from := sec
			if lastReported != 0 {
				from = max(lastReported+1, sec-5)
			}
			var rows []protocol.GatewaySecond
			for s := from; s <= sec; s++ {
				rows = append(rows, g.Metrics.Seconds(s)...)
			}
			hasCandidate := false
			for _, row := range rows {
				if row.Unix == sec && row.Release == snap.Release && row.Stage == snap.Ratio && row.Cohort == "candidate" {
					hasCandidate = true
					break
				}
			}
			if snap.Ratio > 0 && !hasCandidate {
				rows = append(rows, protocol.GatewaySecond{
					RouteTag: protocol.RouteTag{Release: snap.Release, Version: snap.Candidate, Cohort: "candidate", Stage: snap.Ratio},
					Unix:     sec,
				})
			}

			body, err := json.Marshal(protocol.GatewayReport{
				Instance:    instanceID,
				Incarnation: incarnation,
				Revision:    snap.Revision,
				Rows:        rows,
			})
			if err != nil {
				continue
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
			if err != nil {
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("gateway.report_failed", "instance", instanceID, "error", err)
				}
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				lastReported = sec
			} else {
				slog.Warn("gateway.report_failed", "instance", instanceID, "status", resp.StatusCode)
			}
		}
	}
}
