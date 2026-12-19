import { useQueries, useQuery } from '@tanstack/react-query';
import { Activity, Clock3, Database, RadioTower, ShieldAlert, Sparkles } from 'lucide-react';
import { metricQuery, overviewKeys } from '../api/metrics';
import { promTargets } from '../api/prom';
import { ErrorBanner, PageHead, ActiveRoute, useUI } from '../ui';
import { bytes, MetricCard, number } from '../components/Charts';
import LiveTopology from '../components/LiveTopology';

export default function Overview() {
  const { t, connected } = useUI();
  const targets = useQuery({
    queryKey: ['prom-targets'],
    queryFn: promTargets,
    enabled: connected,
    refetchInterval: 5000,
  });
  const queries = useQueries({ queries: overviewKeys.map((key) => metricQuery(key, connected)) });
  const { qps, p99, errors, buffer, wal, active, score, vetos } = Object.fromEntries(
    overviewKeys.map((key, i) => [key, queries[i].data]),
  );
  const failed = overviewKeys.filter((_, i) => queries[i].error);
  return (
    <>
      <PageHead
        title={t('集群总览', 'Cluster overview')}
        description={t(
          '查看线上流量、发布路由与各服务的运行状态。',
          'Live traffic, release routing and service health.',
        )}
      >
        <div className="row muted">
          <Activity />
          {t('每 5 秒刷新', 'Refresh every 5s')}
        </div>
      </PageHead>
      <ActiveRoute />
      <div className="metrics">
        <MetricCard
          icon={Activity}
          label={t('网关 QPS', 'Gateway QPS')}
          value={number(qps)}
          sub={t('最近 1 分钟均值', '1 min average')}
        />
        <MetricCard
          tone="violet"
          icon={Clock3}
          label={t('网关 P99', 'Gateway P99')}
          value={number(p99)}
          sub={t('请求延迟 · ms', 'Latency · ms')}
        />
        <MetricCard
          tone="ochre"
          icon={ShieldAlert}
          label={t('请求错误率', 'Error rate')}
          value={errors == null ? '—' : number(errors, 3) + '%'}
          sub={t('最近 1 分钟', 'Last minute')}
        />
        <MetricCard
          tone="teal"
          icon={Database}
          label={t('采集缓冲区', 'Collector buffer')}
          value={bytes(buffer)}
          sub={'WAL · ' + bytes(wal)}
        />
        <MetricCard
          icon={RadioTower}
          label={t('活跃网关', 'Active gateways')}
          value={number(active)}
          sub={t('参与发布仲裁', 'Release quorum')}
        />
        <MetricCard
          tone="violet"
          icon={Sparkles}
          label={t('语义平均分', 'Semantic mean')}
          value={number(score, 3)}
          sub={t('否决', 'Vetos') + ' · ' + number(vetos)}
        />
      </div>
      <ErrorBanner
        label={'Prometheus · ' + failed.join(', ')}
        error={queries.find((query) => query.error)?.error}
      />
      <ErrorBanner label="Prometheus targets" error={targets.error} />
      <LiveTopology targets={targets.data?.data.activeTargets || []} />
    </>
  );
}
