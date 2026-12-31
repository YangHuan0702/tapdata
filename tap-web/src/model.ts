export type Plugin = {
  kind: string;
  name: string;
  port: number;
  streamSource: boolean;
  streamSink: boolean;
  cursor: boolean;
  location: 'DATABASE'|'TOPIC'|'LOCAL'|'BUCKET';
  parallelSource: boolean;
  incremental: boolean;
};

export const connectionNames: Record<string,string> = Object.create(null);
export const ports: Record<string,number> = Object.create(null);
export const plugins: Record<string,Plugin> = Object.create(null);

import type { Edge, Node } from '@xyflow/react';

export type NodeKind = string;
export const fileFormats = ['CSV', 'JSONL', 'Parquet'] as const;
export type FileFormat = (typeof fileFormats)[number];
export const isFileKind = (kind: NodeKind) => plugins[kind]?.location === 'BUCKET' || plugins[kind]?.location === 'LOCAL';
export type FlowNodeData = {
  label: string;
  kind: NodeKind;
  subtitle: string;
  category: string;
  table: string;
  batch: number;
  enabled: boolean;
  connectionId?: string;
  filePath?: string;
  fileFormat?: FileFormat;
  query?: string;
  rules?: ProcessingRule[];
  delimiter?: string;
  header?: boolean;
  encoding?: string;
  group?: string;
  comment?: string;
  increment?: string;
  timeout?: number;
  retries?: number;
  concurrency?: number;
};
export type FlowNode = Node<FlowNodeData, 'processor'>;
export type FlowEdgeData = { label: string };
export type FlowEdge = Edge<FlowEdgeData, 'dataflow'>;
export const catalog: {
  kind: NodeKind;
  name: string;
  description: string;
  category: string;
  subtitle: string;
}[] = [
  {
    kind: 'filter',
    name: '数据清洗',
    description: '过滤空值、去重和标准化字段',
    category: '数据处理',
    subtitle: 'Filter · 数据质量处理',
  },
  {
    kind: 'transform',
    name: '字段映射',
    description: '映射字段名称，转换数据类型',
    category: '数据处理',
    subtitle: 'Transform · 字段转换',
  },
];
export const clockTime = () => new Date().toLocaleTimeString('zh-CN', { hour12: false });
export type Log = {
  time: string;
  level: 'success' | 'info' | 'warning';
  message: string;
  source: string;
};
// randomUUID is unavailable on ordinary HTTP origins (for example a LAN IP).
let idSequence = 0;
export function createId(prefix = 'item'): string {
  const uuid = globalThis.crypto?.randomUUID?.();
  return `${prefix}-${uuid || `${Date.now().toString(36)}-${(++idSequence).toString(36)}-${Math.random().toString(36).slice(2, 10)}`}`;
}

export type FlowDraft = {
  name: string;
  nodes: FlowNode[];
  edges: FlowEdge[];
  status: string;
  logs: Log[];
  dirty: boolean;
  savedAt: string;
  updatedAt: string;
};
export type WorkspaceFlow = FlowDraft & { id: string; createdAt: string };
export const formatDate = (date: string) =>
  date
    ? new Date(date).toLocaleString('zh-CN', {
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        hour12: false,
      })
    : '—';

export type ProcessingRule = {
  operation: 'keep' | 'assign' | 'deduplicate' | 'map';
  field: string;
  expression: string;
};

export function sourceScopeError(data: FlowNodeData): string {
  if (data.category !== '数据源') return '';
  if (isFileKind(data.kind)) return data.filePath?.trim() ? '' : '请指定要读取的文件路径或对象键';
  if (plugins[data.kind]?.location === 'TOPIC') return data.table?.trim() ? '' : '请指定要读取的 Topic';
  return data.table?.trim() || data.query?.trim() ? '' : '请选择数据表或填写读取 SQL';
}
