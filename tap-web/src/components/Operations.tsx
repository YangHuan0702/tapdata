import { Alerts, OverviewCards, RunHealth } from './Monitoring';
import ExecutionLog, { elapsed } from './ExecutionLog';
import { useEffect, useState } from 'react';
import { ReactFlow, Background, Controls, MarkerType, Position, useReactFlow } from '@xyflow/react';
import { API_BASE, request, type VersionView, send, message, statusNames, type Run, type Report } from '../api';
import { formatDate } from '../model';
import ManagementTable from './ManagementTable';
import Dialog from './Dialog';

export function Badge({ status }: { status: string }) {
  return <span className={'state ' + status}>{statusNames[status] || status}</span>;
}
export function Results({ report, onFocus }: { report: Report; onFocus?: (id: string) => void }) {
  return (
    <div className="results">
      {report.error && (
        <div className="execution-error">
          <p role="alert">
            {report.label} {report.error}{' '}
            {report.node && onFocus && <button onClick={() => onFocus(report.node!)}>定位节点</button>}
          </p>
          {report.trace && (
            <details className="error-trace">
              <summary>查看异常堆栈</summary>
              <pre>{report.trace}</pre>
            </details>
          )}
        </div>
      )}
      {[report.before, report.after].map((rows, i) => {
        if (!rows) return null;
        const keys = Object.keys(rows[0] || {});
        return (
          <div key={i}>
            <h4>
              {i ? '输出' : '输入'}样本 · {rows.length} 行
            </h4>
            <div className="scroll-table">
              <table>
                <thead>
                  <tr>
                    {keys.map((k) => (
                      <th key={k}>{k}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {rows.map((row, n) => (
                    <tr key={n}>
                      {keys.map((k) => (
                        <td key={k}>{String(row[k] ?? 'NULL')}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        );
      })}
      {Object.keys(report.metrics || {}).length > 0 && (
        <table>
          <thead>
            <tr>
              <th>节点</th>
              <th>输入</th>
              <th>输出</th>
              <th>写入</th>
              <th>读取重试</th>
              <th>耗时</th>
              <th>处理速率</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(report.metrics).map(([id, m]) => (
              <tr key={id}>
                <td>{onFocus ? <button onClick={() => onFocus(id)}>{m.label}</button> : m.label}</td>
                <td>{m.inputs}</td>
                <td>{m.outputs}</td>
                <td>{m.written ?? '—'}</td>
                <td>{m.retries || 0}</td>
                <td>{m.ms} ms</td>
                <td>{m.ms ? Math.round((m.outputs * 1000) / m.ms) + ' 行/s' : '—'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}
function FitOnResize() {
  const { fitView } = useReactFlow();
  useEffect(() => {
    const fit = () => void fitView({ padding: 0.18, maxZoom: 1.25 });
    window.addEventListener('resize', fit);
    return () => window.removeEventListener('resize', fit);
  }, [fitView]);
  return null;
}

function ExecutionGraph({ run, report }: { run: Run; report: Report }) {
  const [version, setVersion] = useState<VersionView>();
  const [error, setError] = useState('');
  const [selected, setSelected] = useState('');
  useEffect(() => {
    request<VersionView>('/flows/' + run.flowId + '/versions/' + run.versionId)
      .then(setVersion)
      .catch((e) => setError(message(e)));
  }, [run.flowId, run.versionId]);
  if (!version) return <p>{error || '载入执行版本…'}</p>;
  const nodes = (version.graphDefinition.nodes || []).map((n) => {
    const m = report.metrics?.[n.id];
    const failed = report.node === n.id;
    return {
      id: n.id,
      position: n.position,
      initialWidth: 212,
      initialHeight: 72,
      sourcePosition: Position.Right,
      targetPosition: Position.Left,
      style: { width: 212, borderColor: failed ? '#bf3030' : m ? '#199672' : '#abbacc', borderWidth: 2 },
      data: {
        label: (
          <div>
            <b>{n.data.label}</b>
            <p>
              {failed
                ? '执行失败'
                : m
                  ? m.inputs + ' 入 · ' + m.outputs + ' 出 · ' + m.ms + ' ms'
                  : n.data.enabled
                    ? '未完成'
                    : '已禁用'}
            </p>
          </div>
        ),
      },
    };
  });
  const edges = (version.graphDefinition.edges || []).map((e) => ({
    id: e.id,
    source: e.source,
    target: e.target,
    type: 'straight',
    markerEnd: { type: MarkerType.ArrowClosed },
  }));
  const metric = report.metrics?.[selected];
  return (
    <>
      <div className="run-canvas">
        <ReactFlow
          nodes={nodes}
          edges={edges}
          fitView
          minZoom={0.05}
          fitViewOptions={{ padding: 0.18, maxZoom: 1.25 }}
          nodesDraggable={false}
          nodesConnectable={false}
          onNodeClick={(_, n) => setSelected(n.id)}
        >
          <FitOnResize />
          <Background />
          <Controls showInteractive={false} />
        </ReactFlow>
      </div>
      {metric && (
        <p>
          {metric.label} · 处理 {metric.outputs} 行 · {metric.ms} ms{' '}
          {metric.written !== undefined ? ' · 写入 ' + metric.written + ' 行' : ''}
        </p>
      )}
    </>
  );
}
export default function Operations({
  flow = '',
  alerts = false,
  home = false,
  refresh,
  onFocus,
}: {
  flow?: string;
  alerts?: boolean;
  home?: boolean;
  refresh: () => void;
  onFocus?: (id: string) => void;
}) {
  const [runs, setRuns] = useState<Run[]>([]);
  const [error, setError] = useState('');
  const [detailId, select] = useState<string>();
  const detail = runs.find((r) => r.id === detailId);
  const report: Report = detail?.detail ? JSON.parse(detail.detail) : { metrics: {} };
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    let active = true;
    async function load() {
      try {
        if (alerts && !detailId) return;
        const next = await request<Run[]>(alerts ? '/runs?executionId='+detailId : '/runs?flow='+flow);
        if (active) {
          setRuns(next);
          setError('');
        }
      } catch (e) {
        if (active) setError(message(e));
      }
    }
    load();
    const timer = setInterval(load, 5000);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [flow, attempt, alerts, detailId]);
  async function act(r: Run, action: string) {
    try {
      if (action === 'retry') {
        if (!confirm('重新执行 v' + r.revision + ' 可能重复写入已经成功的批次，确认重试？')) return;
        await send('/flows/' + r.flowId + '/run?retry=' + r.id);
      } else await send('/runs/' + r.id + '/' + action, undefined, 'PUT');
      setAttempt((n) => n + 1);
      refresh();
    } catch (e) {
      setError(message(e));
    }
  }
  async function releaseUi(id: string) {
    try {
      await send('/runs/' + id + '/release-ui', undefined, 'PUT');
      setRuns(current => current.map(r => r.id === id ? { ...r, webUiUntil: undefined } : r));
    } catch (e) {
      setError(message(e));
    }
  }

  const volumes = runs
    .filter((r) => r.detail)
    .slice(0, 24)
    .reverse()
    .map((r) => {
      const result: Report = JSON.parse(r.detail!);
      return {
        name: r.name,
        date: r.startedAt,
        count: Object.values(result.metrics || {}).reduce((sum, m) => sum + (m.written ?? (m.role === '数据目标' ? m.outputs : 0)), 0),
      };
    });
  const max = Math.max(1, ...volumes.map((v) => v.count));
  return (
    <>
      {error && <p role="alert">{error}</p>}
      {home && (
        <>
          <div className="summary-cards">
            <OverviewCards />
            <a href="#runs">
              近 24 次写入行数 <b>{volumes.reduce((a, b) => a + b.count, 0).toLocaleString()}</b>
            </a>
          </div>
          {volumes.length > 0 && (
            <section className="trend">
              <strong>每次执行写入行数</strong>
              <div>
                {volumes.map((v, i) => (
                  <i
                    key={i}
                    style={{ height: Math.max(3, (v.count / max) * 100) + '%' }}
                    title={v.name + ' · ' + formatDate(v.date) + ' · ' + v.count + ' 行'}
                  />
                ))}
              </div>
            </section>
          )}
        </>
      )}
      {alerts ? <Alerts open={select} /> : <ManagementTable
        rows={home ? runs.slice(0, 5) : runs}
        title={flow ? '流程运行日志' : home ? '最近执行' : '执行记录'}
        emptyText={'暂无执行记录'}
        placeholder="搜索流程或错误"
        rowKey={(r) => r.id}
        searchText={(r) => r.name + ' ' + r.detail}
        filters={[
          {
            key: 'state',
            label: '状态',
            options: Object.entries(statusNames).map(([value, label]) => ({ value, label })),
            value: (r) => r.state,
          },
        ]}
        columns={[
          {
            key: 'name',
            title: '流程 / 版本',
            render: (r) => (
              <a href={'#edit/' + r.flowId}>
                {r.name} · v{r.revision} · {r.streaming ? '实时' : '批量'}
              </a>
            ),
          },
          { key: 'status', title: '执行状态', render: (r) => <Badge status={r.state} /> },
          {
            key: 'progress',
            title: '最近进展',
            render: (r) => <span className="run-progress" title={r.progress}>{r.progress || '—'}</span>,
          },
          { key: 'time', title: '开始时间', render: (r) => formatDate(r.startedAt) },
          {
            key: 'duration',
            title: '耗时',
            render: (r) =>
              r.finishedAt
                ? Math.max(0, Date.parse(r.finishedAt) - Date.parse(r.startedAt)) + ' ms'
                : elapsed(r.startedAt),
          },
          {
            key: 'actions',
            title: '操作',
            render: (r) => (
              <div className="table-actions">
                <button onClick={() => select(r.id)}>日志</button>
                {!r.finishedAt && <button onClick={() => act(r, 'stop')}>停止</button>}
                {['FAILED', 'STOPPED'].includes(r.state) && (
                  <button onClick={() => act(r, 'retry')}>重试</button>
                )}
                {r.state === 'FAILED' && !r.acknowledged && (
                  <button onClick={() => act(r, 'ack')}>确认告警</button>
                )}
              </div>
            ),
          },
        ]}
      />}
      {detail && (
        <Dialog title={detail.name + ' · v' + detail.revision} onClose={() => select(undefined)}>
          <div className="run-meta">
            <Badge status={detail.state} />
            {alerts && detail.state === 'FAILED' && <button className="button" onClick={() => act(detail,'retry')}>重试</button>}
            <span>{detail.streaming ? '实时同步' : '批量同步'} · {detail.taskMemory ?? 256} MiB</span>
            {detail.state === 'RUNNING' && detail.phase && <span>Flink · {detail.phase}</span>}
            {(detail.phase === 'RUNNING' && detail.state === 'RUNNING' || detail.webUiUntil) &&
              <a href={API_BASE + '/runs/' + detail.id + '/flink/'} target="_blank" rel="noreferrer">打开 Flink Web UI ↗</a>}
            <span>{formatDate(detail.startedAt)} — {detail.finishedAt ? formatDate(detail.finishedAt) : '尚未结束'}</span>
            {detail.webUiUntil && (
              <span className="run-retention">
                Flink Web UI 最晚保留至 {new Date(detail.webUiUntil).toLocaleTimeString('zh-CN', {hour12:false})}
                <button className="button" onClick={() => releaseUi(detail.id)}>提前释放</button>
              </span>
            )}
          </div>
          {error && <p role="alert">{error}</p>}
          <RunHealth key={detail.id} run={detail}/>
          <div className="run-layout">
            <div className="run-overview">
              <section className="run-graph">
                <h3>执行流程图</h3>
                <ExecutionGraph key={detail.id} run={detail} report={report} />
              </section>
              <section className="run-metrics">
                <h3>节点执行明细</h3>
                {!Object.keys(report.metrics || {}).length && <p>暂无节点执行指标</p>}
                <Results report={{ ...report, error: undefined, trace: undefined }}
                  onFocus={onFocus ? id => { select(undefined); onFocus(id); } : undefined} />
              </section>
            </div>
            <aside className="run-logs">
              {report.error && <Results report={{ ...report, metrics: {}, before: undefined, after: undefined }}
                onFocus={onFocus ? id => { select(undefined); onFocus(id); } : undefined} />}
              <ExecutionLog key={detail.id} run={detail} />
            </aside>
          </div>
        </Dialog>
      )}
    </>
  );
}
