import { promQuery, scalarValue } from './prom';

const qps = 'sum(rate(evohelix_gateway_requests_total[1m]))';
const samples = 'sum(evohelix_online_eval_samples_total)';

export const metrics = {
  qps,
  p99: 'histogram_quantile(0.99, sum by (le) (rate(evohelix_gateway_latency_ms_bucket[1m])))',
  errors: '(sum(rate(evohelix_gateway_failed_requests_total[1m])) or vector(0)) / ' + qps + ' * 100',
  buffer: 'sum(evohelix_collector_buffer_bytes)',
  peak: 'max(evohelix_collector_peak_bytes)',
  wal: 'sum(evohelix_collector_wal_bytes)',
  active: 'max(evohelix_release_active_gateways)',
  samples,
  score: 'sum(evohelix_online_eval_score_sum) / ' + samples,
  vetos: 'sum(evohelix_online_eval_vetos_total) or (0 * ' + samples + ')',
  tiers: 'sum by (tier) (increase(evohelix_proxy_requests_total[15m]))',
  replay: 'sum(rate(evohelix_proxy_requests_total[1m]))',
  inference: 'sum(rate(evohelix_model_consumer_requests_total[1m])) or sum(rate(inference_starts_total[1m]))',
  poison: 'sum(evohelix_inference_poison_pill_total) or sum(inference_poison_pill_total)',
  limited: 'sum(inference_http_429_total)',
  inflight: 'sum(inference_inflight)',
  fencing: 'sum(evohelix_scheduler_fencing_rejected_total)',
  reclaim: 'sum(evohelix_scheduler_lease_reclaimed_total)',
  pods: 'sum by (state) (evohelix_sandbox_pods)',
  ready: 'sum(evohelix_sandbox_pods{state="ready"})',
  mock429: 'sum(evohelix_mock_429_total)',
  lag: 'sum(kafka_consumergroup_lag)',
  up: 'sum(up)',
};

export const overviewKeys = ['qps', 'p99', 'errors', 'buffer', 'wal', 'active', 'score', 'vetos'];

export function metricQuery(key, enabled) {
  return {
    queryKey: ['metric', key],
    queryFn: ({ signal }) => promQuery(metrics[key], signal),
    enabled,
    refetchInterval: 5000,
    select: scalarValue,
  };
}
