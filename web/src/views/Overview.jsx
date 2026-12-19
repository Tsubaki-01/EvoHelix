import { useQueries, useQuery } from '@tanstack/react-query';
import {
  Activity,
  ArrowUpRight,
  Clock3,
  Database,
  GitFork,
  RadioTower,
  ShieldAlert,
  Sparkles,
} from 'lucide-react';
import { metricQuery, overviewKeys } from '../api/metrics';
import { promTargets } from '../api/prom';
import { ErrorBanner, PageHead, useActiveRoute, useUI } from '../ui';
import { bytes, MetricCard, number } from '../components/Charts';
import LiveTopology from '../components/LiveTopology';

function ActiveRoute() {
  const { t } = useUI();
  const { data: route, error } = useActiveRoute();
  const ratio = route?.canary_ratio;
  return (
    <section className="panel">
      <div className="route">
        <h2>
          <GitFork />
          {t('当前路由', 'Active route')}
        </h2>
        <div>
          <small>{t('稳定版本', 'Stable')}</small>
          <code>{route?.stable_version || '—'}</code>
        </div>
        <div>
          <small>{t('灰度版本', 'Canary')}</small>
          <code>{route?.canary_version || '—'}</code>
        </div>
        <div>
          <small>{t('灰度流量', 'Canary traffic')}</small>
          <div className="row">
            <div className="track">
              <i style={{ width: (ratio || 0) + '%' }} />
            </div>
            <code>{ratio == null ? '—' : ratio + '%'}</code>
          </div>
        </div>
        <div>
          <small>{t('代次', 'Generation')}</small>
          <code>{route?.generation ?? '—'}</code>
        </div>
        <div>
          <small>{t('发布 ID', 'Release ID')}</small>
          {route?.release_id ? (
            <a href={'#/releases/' + encodeURIComponent(route.release_id)}>
              {route.release_id}
              <ArrowUpRight />
            </a>
          ) : (
            '—'
          )}
        </div>
      </div>
      <ErrorBanner error={error} label="GET /route" />
    </section>
  );
}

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
