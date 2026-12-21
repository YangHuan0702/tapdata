import type { FlowEdge, FlowNode, FlowVersion, WorkspaceFlow } from './model';

const API_BASE = ((import.meta as ImportMeta & { env: { VITE_API_BASE_URL?: string } }).env.VITE_API_BASE_URL || '/tapflow-api/v1').replace(/\/$/, '');

type FlowView = { id: string; name: string; description?: string; status?: string; graphDefinition: { nodes?: FlowNode[]; edges?: FlowEdge[] }; createdAt: string; updatedAt: string };
type VersionView = { id: string; flowId: string; revision: number; name: string; graphDefinition: { nodes?: FlowNode[]; edges?: FlowEdge[] }; createdAt: string };

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, { headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) }, ...init });
  if (!response.ok) throw new Error(`${response.status} ${await response.text()}`);
  return response.status === 204 ? undefined as T : response.json() as Promise<T>;
}

const graph = (flow: Pick<WorkspaceFlow, 'nodes' | 'edges'>) => ({ schemaVersion: 1, nodes: flow.nodes, edges: flow.edges });
const toFlow = (item: FlowView): WorkspaceFlow => ({
  id: item.id,
  name: item.name,
  nodes: item.graphDefinition?.nodes || [],
  edges: item.graphDefinition?.edges || [],
  createdAt: item.createdAt,
  updatedAt: item.updatedAt,
  savedAt: item.updatedAt,
  running: item.status === 'RUNNING',
  elapsed: 0,
  dirty: false,
  logs: [],
});

export async function listFlows() { return (await request<FlowView[]>('/flows')).map(toFlow); }
export async function createFlow(flow: Pick<WorkspaceFlow, 'name' | 'nodes' | 'edges'>) {
  return toFlow(await request<FlowView>('/flows', { method: 'POST', body: JSON.stringify({ name: flow.name, graphDefinition: graph(flow) }) }));
}
export async function updateFlow(flow: Pick<WorkspaceFlow, 'id' | 'name' | 'nodes' | 'edges'>) {
  return toFlow(await request<FlowView>(`/flows/${encodeURIComponent(flow.id)}`, { method: 'PUT', body: JSON.stringify({ name: flow.name, graphDefinition: graph(flow) }) }));
}
export async function listVersions(flowId: string): Promise<FlowVersion[]> {
  return (await request<VersionView[]>(`/flows/${encodeURIComponent(flowId)}/versions`)).map(version => ({
    id: version.id, flowId: version.flowId, name: version.name, revision: version.revision, savedAt: version.createdAt,
    nodes: version.graphDefinition?.nodes || [], edges: version.graphDefinition?.edges || [],
  }));
}
export async function createVersion(flowId: string) {
  const version = await request<VersionView>(`/flows/${encodeURIComponent(flowId)}/versions`, { method: 'POST', body: JSON.stringify({ createdBy: 'web' }) });
  return { id: version.id, flowId: version.flowId, name: version.name, revision: version.revision, savedAt: version.createdAt, nodes: version.graphDefinition?.nodes || [], edges: version.graphDefinition?.edges || [] } as FlowVersion;
}
export async function isApiAvailable() { try { await request('/flows'); return true; } catch { return false; } }
