import type { FlowEdge, FlowNode, FlowNodeData, WorkspaceFlow } from './model';

export const API_BASE = (
  (import.meta as ImportMeta & { env: { VITE_API_BASE_URL?: string } }).env.VITE_API_BASE_URL ||
  '/tapflow-api/v1'
).replace(/\/$/, '');

export type FlowView = {
  id: string;
  name: string;
  description?: string;
  status?: string;
  graphDefinition: { nodes?: FlowNode[]; edges?: FlowEdge[] };
  createdAt: string;
  updatedAt: string;
};
export type VersionView = {
  id: string;
  flowId: string;
  revision: number;
  name: string;
  graphDefinition: { nodes?: FlowNode[]; edges?: FlowEdge[] };
  createdAt: string;
};

export async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) },
    ...init,
  });
  const text = await response.text();
  if (!response.ok) {
    let message = '请求失败 (' + response.status + ')';
    try {
      message = JSON.parse(text).message || message;
    } catch {
      /* proxy error */
    }
    throw new Error(message);
  }
  return text ? (JSON.parse(text) as T) : (undefined as T);
}

const graph = (flow: Pick<WorkspaceFlow, 'nodes' | 'edges'>) => ({
  schemaVersion: 1,
  nodes: flow.nodes,
  edges: flow.edges,
});
export const toFlow = (item: FlowView): WorkspaceFlow => ({
  id: item.id,
  name: item.name,
  nodes: item.graphDefinition?.nodes || [],
  edges: item.graphDefinition?.edges || [],
  createdAt: item.createdAt,
  updatedAt: item.updatedAt,
  savedAt: item.updatedAt,
  status: item.status || '',
  dirty: false,
  logs: [],
});

export async function createFlow(flow: Pick<WorkspaceFlow, 'name' | 'nodes' | 'edges'>) {
  return toFlow(
    await request<FlowView>('/flows', {
      method: 'POST',
      body: JSON.stringify({ name: flow.name, graphDefinition: graph(flow) }),
    }),
  );
}
export type ConnectionKind = string;
export type DataConnection = {
  id: string;
  name: string;
  kind: ConnectionKind;
  host?: string;
  port?: number;
  bucket?: string;
  region?: string;
  rootDirectory?: string;
  database: string;
  username: string;
  password?: string;
  credentialRef?: string;
};
export const listConnections = () => request<DataConnection[]>('/connections');
export const createConnection = (config: Omit<DataConnection, 'id'>, id?: string) =>
  request<DataConnection>('/connections' + (id ? '/' + id : ''), {
    method: id ? 'PUT' : 'POST',
    body: JSON.stringify(config),
  });

export function connectionLocation(connection: DataConnection) {
  if (connection.bucket) return `s3://${connection.bucket}`;
  if (connection.rootDirectory) return connection.rootDirectory || '';
  return `${connection.host}:${connection.port}`;
}
export type Summary = {
  id: string;
  name: string;
  description?: string;
  archived: boolean;
  status: string;
  updatedAt: string;
  createdAt: string;
  minutes: number;
  streaming?: boolean;
  taskMemory?: number;
  resources?: string;
  revision?: number;
  lastRun?: string;
  components?: string;
};
export type Metric = {
  label: string;
  role: string;
  inputs: number;
  outputs: number;
  written?: number;
  retries?: number;
  ms: number;
};
export type Report = {
  error?: string;
  trace?: string;
  label?: string;
  node?: string;
  message?: string;
  metrics: Record<string, Metric>;
  before?: Record<string, unknown>[];
  after?: Record<string, unknown>[];
};
export type Run = {
  streaming?: boolean;
  taskMemory?: number;
  resources?: string;
  observedAt?: string;
  inputAt?: string;
  checkpointAt?: string;
  checkpointId?: number;
  phase?: string;
  webUiUntil?: string;
  progress?: string;
  id: string;
  flowId: string;
  versionId: string;
  revision: number;
  name: string;
  startedAt: string;
  finishedAt?: string;
  state: string;
  detail?: string;
  acknowledged: boolean;
};
export type Field = { field: string; dtype: string; pk: boolean };
export type Tables = Record<string, Field[]>;
export const send = <T = void>(path: string, body?: unknown, method = 'POST') =>
  request<T>(path, { method, body: JSON.stringify(body) });
export const getFlow = (id: string) => request<FlowView>('/flows/' + id).then(toFlow);
export async function metadata(id: string) {
  const result = await send<{ tables: Tables; error?: string }>('/connections/' + id + '/metadata');
  if (result.error) throw Error(result.error);
  return result.tables;
}
export const components = (s: Summary): FlowNodeData[] => JSON.parse(s.components || '[]');
export const statusNames: Record<string, string> = {
  RUNNING: '运行中',
  PAUSED: '已暂停',
  FAILED: '失败',
  DRAFT: '草稿',
  SUCCESS: '成功',
  QUEUED: '排队中',
  STOPPED: '已停止',
  STOPPING: '停止中',
  PUBLISHED: '已发布',
};
export const message = (error: unknown) => (error instanceof Error ? error.message : '请求失败');
export function exportGraph(flow: Pick<WorkspaceFlow, 'nodes' | 'edges' | 'name'>) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(
    new Blob([JSON.stringify({ version: 1, name: flow.name, ...graph(flow) }, null, 2)], {
      type: 'application/json',
    }),
  );
  a.download = flow.name + '.json';
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
