import { plugins } from './model';
import { sourceScopeError, isFileKind, type FlowNode, type FlowEdge } from './model';
import type { DataConnection } from './api';

export function checkNode(n: FlowNode['data']) {
  if (!n.enabled) return '';
  if (!n.label.trim()) return '请填写节点名称';
  if (!Number.isInteger(n.batch) || n.batch < 1 || n.batch > 100000) return '批次大小应为 1 到 100000';
  if (n.category === '数据处理') return n.rules?.length || n.table ? '' : '请添加处理规则';
  if (!n.connectionId) return '请选择数据连接';
  if (n.increment !== undefined && !n.increment.trim()) return '请填写增量字段';
  if (n.category === '数据源') return sourceScopeError(n);
  if (isFileKind(n.kind)) return n.filePath?.trim() ? '' : '请指定目标路径';
  return n.table?.trim() ? '' : plugins[n.kind]?.location === 'TOPIC' ? '请填写 Topic' : '请填写目标表';
}
export function problems(nodes: FlowNode[], edges: FlowEdge[], connections: DataConnection[]) {
  const issues: { id: string; text: string }[] = [];
  const active = nodes.filter((n) => n.data.enabled);
  const ids = new Set(active.map((n) => n.id));
  const links = edges.filter((e) => ids.has(e.source) && ids.has(e.target));
  for (const role of ['数据源', '数据目标'])
    if (!active.some((n) => n.data.category === role))
      issues.push({ id: '', text: '缺少已启用的' + role });
  for (const { id, data } of active) {
    const add = (text: string) => issues.push({ id, text: data.label + ' · ' + text });
    const error = checkNode(data);
    if (error) add(error);
    if (
      data.connectionId &&
      !connections.some((c) => c.id === data.connectionId && c.kind === data.kind)
    )
      add('连接已失效');
    if (data.category !== '数据源' && !links.some((e) => e.target === id)) add('缺少有效上游');
    if (data.category !== '数据目标' && !links.some((e) => e.source === id)) add('缺少有效下游');
  }
  return issues;
}
export function layout(nodes: FlowNode[], edges: FlowEdge[]) {
  const depth = new Map<string, number>();
  const counts = new Map<number, number>();
  function column(id: string): number {
    if (depth.has(id)) return depth.get(id)!;
    depth.set(id, 0);
    const index = Math.max(0, ...edges.filter((e) => e.target === id).map((e) => column(e.source) + 1));
    depth.set(id, index);
    return index;
  }
  return nodes.map((node) => {
    const col = column(node.id),
      row = counts.get(col) || 0;
    counts.set(col, row + 1);
    return { ...node, position: { x: col * 320, y: row * 220 } };
  });
}
export function graphOf(nodes: FlowNode[], edges: FlowEdge[]) {
  return {
    schemaVersion: 1,
    nodes: nodes.map(({ id, position, data }) => ({ id, type: 'processor', position, data })),
    edges: edges.map(({ id, source, target, data }) => ({ id, source, target, type: 'dataflow', data })),
  };
}
