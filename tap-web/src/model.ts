import type { Edge, Node } from '@xyflow/react';

export type NodeKind = 'mysql' | 'kafka' | 'filter' | 'transform' | 'postgres' | 'warehouse';
export type FlowNodeData = { label: string; kind: NodeKind; subtitle: string; category: string; table: string; batch: number; enabled: boolean; running?: boolean; records?: number; rate?: number };
export type FlowNode = Node<FlowNodeData, 'processor'>;
export type FlowEdgeData = { total: number; rate: number; running: boolean; label: string };
export type FlowEdge = Edge<FlowEdgeData, 'dataflow'>;
export const catalog: {kind: NodeKind; name: string; description: string; category: string; subtitle: string}[] = [
  {kind:'mysql',name:'MySQL',description:'从 MySQL 数据库增量读取数据',category:'数据源',subtitle:'MySQL · CDC 增量同步'},
  {kind:'kafka',name:'Apache Kafka',description:'订阅消息队列，实时消费事件',category:'数据源',subtitle:'Kafka · 消息订阅'},
  {kind:'filter',name:'数据清洗',description:'过滤空值、去重和标准化字段',category:'数据处理',subtitle:'Filter · 数据质量处理'},
  {kind:'transform',name:'字段映射',description:'映射字段名称，转换数据类型',category:'数据处理',subtitle:'Transform · 字段转换'},
  {kind:'postgres',name:'PostgreSQL',description:'将处理后的数据写入 PostgreSQL',category:'数据目标',subtitle:'PostgreSQL · 数据写入'},
  {kind:'warehouse',name:'ClickHouse',description:'将实时数据写入分析型数据仓库',category:'数据目标',subtitle:'ClickHouse · 分析存储'},
];
export const initialNodes: FlowNode[] = [
  {id:'mysql',type:'processor',position:{x:20,y:75},data:{label:'订单数据库',kind:'mysql',subtitle:'MySQL · CDC 增量同步',category:'数据源',table:'commerce.orders',batch:1000,enabled:true}},
  {id:'kafka',type:'processor',position:{x:20,y:295},data:{label:'用户行为事件',kind:'kafka',subtitle:'Kafka · 消息订阅',category:'数据源',table:'user.events',batch:500,enabled:true}},
  {id:'clean',type:'processor',position:{x:370,y:75},data:{label:'订单数据清洗',kind:'filter',subtitle:'Filter · 数据质量处理',category:'数据处理',table:'order_id != null',batch:1000,enabled:true}},
  {id:'mapping',type:'processor',position:{x:370,y:295},data:{label:'事件字段映射',kind:'transform',subtitle:'Transform · 字段转换',category:'数据处理',table:'user_id → customer_id',batch:1000,enabled:true}},
  {id:'postgres',type:'processor',position:{x:720,y:75},data:{label:'业务数据仓库',kind:'postgres',subtitle:'PostgreSQL · 数据写入',category:'数据目标',table:'warehouse.fact_orders',batch:1000,enabled:true}},
  {id:'warehouse',type:'processor',position:{x:720,y:295},data:{label:'实时分析引擎',kind:'warehouse',subtitle:'ClickHouse · 分析存储',category:'数据目标',table:'analytics.user_events',batch:2000,enabled:true}},
];
export const initialEdges: FlowEdge[] = [
  {id:'e1',source:'mysql',target:'clean',type:'dataflow',data:{total:128640,rate:1248,running:true,label:'订单数据'}},
  {id:'e2',source:'clean',target:'postgres',type:'dataflow',data:{total:128512,rate:1246,running:true,label:'清洗结果'}},
  {id:'e3',source:'kafka',target:'mapping',type:'dataflow',data:{total:86420,rate:856,running:true,label:'行为事件'}},
  {id:'e4',source:'mapping',target:'warehouse',type:'dataflow',data:{total:86420,rate:856,running:true,label:'映射结果'}},
];
export const compact = (n: number) => n >= 1000000 ? `${(n/1000000).toFixed(2)}M` : n >= 1000 ? `${(n/1000).toFixed(1)}k` : String(n);
export const number = (n: number) => Math.round(n).toLocaleString('en-US');
export const clockTime = () => new Date().toLocaleTimeString('zh-CN', {hour12:false});
export type Log = {time: string; level: 'success' | 'info' | 'warning'; message: string; source: string};
export type SavedFlow = {version: 1; name: string; nodes: FlowNode[]; edges: FlowEdge[]; savedAt: string};
export function loadFlow(): SavedFlow | null {
  try {
    const raw = JSON.parse(localStorage.getItem('tapflow-workspace') || 'null') as SavedFlow | null;
    if (raw?.version !== 1 || typeof raw.name !== 'string' || !Array.isArray(raw.nodes) || !Array.isArray(raw.edges)) return null;
    if (!raw.nodes.every(n => n.id && n.position && n.data && catalog.some(c => c.kind === n.data.kind))) return null;
    if (!raw.edges.every(e => e.id && e.data && Number.isFinite(e.data.total) && raw.nodes.some(n => n.id === e.source) && raw.nodes.some(n => n.id === e.target))) return null;
    return raw;
  } catch { return null; }
}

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
  running: boolean;
  elapsed: number;
  logs: Log[];
  dirty: boolean;
  savedAt: string;
  updatedAt: string;
};
export type WorkspaceFlow = FlowDraft & { id: string; createdAt: string };
export type FlowVersion = {
  id: string;
  flowId: string;
  name: string;
  revision: number;
  savedAt: string;
  nodes: FlowNode[];
  edges: FlowEdge[];
};
export type Workspace = { schema: 2; flows: WorkspaceFlow[]; versions: FlowVersion[] };
export const workspaceKey = 'tapflow-workspace-v2';

export function loadWorkspace(): Workspace {
  try {
    const raw = JSON.parse(localStorage.getItem(workspaceKey) || 'null') as Workspace | null;
    if (raw?.schema === 2 && Array.isArray(raw.flows) && Array.isArray(raw.versions)
      && raw.flows.every(f => f.id && typeof f.name === 'string' && Array.isArray(f.nodes) && Array.isArray(f.edges) && Array.isArray(f.logs))) return raw;
  } catch { /* Fall back to the previous workspace or the example. */ }
  const legacy = loadFlow();
  const date = legacy?.savedAt || new Date().toISOString();
  const flow: WorkspaceFlow = {
    id: 'flow_commerce_01', name: legacy?.name || '电商业务实时数据同步',
    nodes: legacy?.nodes || initialNodes, edges: legacy?.edges || initialEdges,
    createdAt: date, updatedAt: date, savedAt: legacy?.savedAt || '',
    running: true, elapsed: 0, dirty: false,
    logs: [{ time: clockTime(), level: 'info', source: '工作空间', message: legacy ? '已加载上次保存的流程' : '示例流程已就绪，进入编排页可查看模拟数据传输' }],
  };
  return { schema: 2, flows: [flow], versions: legacy ? [{ id: createId('version'), flowId: flow.id, name: flow.name, revision: 1, savedAt: date, nodes: flow.nodes, edges: flow.edges }] : [] };
}
export const formatDate = (date: string) => date ? new Date(date).toLocaleString('zh-CN', { year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false }) : '—';
