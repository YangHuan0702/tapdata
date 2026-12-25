import { useState, useEffect } from 'react';
import Dialog from './Dialog';
import { request, message, send, type VersionView, type FlowView } from '../api';
import { formatDate, type FlowNode, type FlowEdge } from '../model';

type Graph = { nodes: FlowNode[]; edges: FlowEdge[]; name: string };
type Entry = {
  id: string;
  revision: number;
  createdAt: string;
  createdBy: string;
  note?: string;
  nodes: number;
  edges: number;
};
function changes(from: Graph, to: Graph) {
  const result: string[] = [];
  if (from.name !== to.name) result.push(from.name + ' → ' + to.name);
  for (const node of from.nodes) {
    const next = to.nodes.find((n) => n.id === node.id);
    if (!next) {
      result.push('删除节点 ' + node.data.label);
      continue;
    }
    for (const key of new Set([...Object.keys(node.data), ...Object.keys(next.data)])) {
      const a = JSON.stringify(node.data[key as keyof typeof node.data]),
        b = JSON.stringify(next.data[key as keyof typeof next.data]);
      if (a !== b) result.push(node.data.label + ' · ' + key + ' ' + (a || '空') + ' → ' + (b || '空'));
    }
  }
  for (const n of to.nodes)
    if (!from.nodes.some((other) => other.id === n.id)) result.push('新增节点 ' + n.data.label);
  for (const graph of [from, to]) {
    const labels = (id: string) => graph.nodes.find((n) => n.id === id)?.data.label || id;
    for (const e of graph.edges)
      if (
        !(graph === from ? to : from).edges.some(
          (other) => other.source === e.source && other.target === e.target,
        )
      )
        result.push(
          (graph === from ? '删除连线 ' : '新增连线 ') + labels(e.source) + ' → ' + labels(e.target),
        );
  }
  return result;
}

export default function History({
  id,
  current,
  expected,
  onClose,
  onRestore,
  onPublish,
}: {
  id: string;
  current: Graph;
  expected: string;
  onClose: () => void;
  onRestore: (flow: FlowView) => void;
  onPublish: (version: string) => void;
}) {
  const [entries, setEntries] = useState<Entry[]>([]);
  const [version, setVersion] = useState('');
  const [base, setBase] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const [diff, setDiff] = useState<string[]>();
  const path = '/flows/' + id;
  useEffect(() => {
    request<Entry[]>(path + '/history')
      .then(setEntries)
      .catch((e) => setError(message(e)));
  }, [path]);
  useEffect(() => {
    let active = true;
    async function graph(key: string) {
      if (!key) return current;
      const v = await request<VersionView>(path + '/versions/' + key);
      return {
        name: v.name,
        nodes: v.graphDefinition.nodes || [],
        edges: v.graphDefinition.edges || [],
      };
    }
    setDiff(undefined);
    if (version)
      Promise.all([graph(base), graph(version)])
        .then(([a, b]) => {
          if (active) setDiff(changes(a, b));
        })
        .catch((e) => setError(message(e)));
    return () => {
      active = false;
    };
  }, [path, version, base]);
  async function restore() {
    if (!confirm('系统将备份当前草稿，然后恢复此版本，继续？')) return;
    setBusy(true);
    try {
      onRestore(
        await send<FlowView>(path + '/restore/' + version + '?expected=' + encodeURIComponent(expected)),
      );
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }
  return (
    <Dialog title="版本记录" onClose={onClose}>
      {error && <p role="alert">{error}</p>}
      {!entries.length && <p>暂无已保存的版本</p>}
      {entries.map((v) => (
        <button
          className={'history-item ' + (v.id === version ? 'chosen' : '')}
          onClick={() => setVersion(v.id)}
          key={v.id}
        >
          <b>
            v{v.revision} · {v.note || v.createdBy}
          </b>
          <small>
            {formatDate(v.createdAt)} · {v.nodes} 个节点 · {v.edges} 条连线
          </small>
        </button>
      ))}
      {version && (
        <>
          <label className="form-label">
            与所选版本对比
            <select value={base} onChange={(e) => setBase(e.target.value)}>
              <option value="">当前草稿</option>
              {entries.map((v) => (
                <option key={v.id} value={v.id}>
                  v{v.revision}
                </option>
              ))}
            </select>
          </label>
          <div className="diff">
            {diff ? (diff.length ? diff.map((s, i) => <p key={i}>{s}</p>) : '配置相同') : '正在对比…'}
          </div>
          <div className="modal-actions">
            <button className="button button-light" disabled={busy} onClick={restore}>
              恢复此版本
            </button>
            <button className="button button-primary" onClick={() => onPublish(version)}>
              发布此版本
            </button>
          </div>
        </>
      )}
    </Dialog>
  );
}
