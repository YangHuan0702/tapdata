import { useCallback, useEffect, useRef, useState } from 'react';
import { ReactFlowProvider } from '@xyflow/react';
import { Activity, ArrowRight, ArrowUpRight, Check, ChevronDown, ChevronRight, Clock3, Database, FileClock, GitBranch, Layers, Pause, Play, Plus, Radio, Save, Workflow, X } from 'lucide-react';
import FlowEditor from './components/FlowEditor';
import { advanceEdges } from './simulation';
import ManagementTable from './components/ManagementTable';
import Dialog from './components/Dialog';
import { ConnectorIcon } from './components/FlowElements';
import { catalog, clockTime, compact, createId, formatDate, loadWorkspace, number, workspaceKey } from './model';
import { createFlow as createFlowApi, createVersion as createVersionApi, isApiAvailable, listFlows, listVersions, updateFlow as updateFlowApi } from './api';
import type { FlowDraft, FlowNode, FlowVersion, NodeKind, Workspace, WorkspaceFlow } from './model';

type Page = 'flows' | 'connections' | 'monitoring' | 'versions' | 'editor';
type ConnectionRow = { id: string; node: FlowNode; flow: WorkspaceFlow };
const pageInfo = {
  flows: { title: '数据流编排', subtitle: '管理数据流与同步任务，从每一次连接开始。', english: 'DATA FLOWS', icon: Workflow },
  connections: { title: '数据连接', subtitle: '统一查看数据源与目标连接，让每一个端点清晰可见。', english: 'CONNECTIONS', icon: Database },
  monitoring: { title: '运行监控', subtitle: '跟踪流程状态与传输指标，掌握每一条数据流的运行情况。', english: 'OBSERVABILITY', icon: Activity },
  versions: { title: '版本记录', subtitle: '记录每一次保存，随时查看与恢复数据流配置。', english: 'VERSION HISTORY', icon: Layers },
};
const flowStatus = (flow: WorkspaceFlow) => flow.running ? 'running' : flow.nodes.length ? 'paused' : 'draft';
const statusNames: Record<string, string> = {running: '运行中', paused: '已暂停', draft: '草稿'};
const statusOptions = Object.entries(statusNames).map(([value, label]) => ({value, label}));
const sourceTotal = (flow: WorkspaceFlow) => flow.edges.filter(edge => flow.nodes.find(node => node.id === edge.source)?.data.category === '数据源').reduce((sum, edge) => sum + (edge.data?.total || 0), 0);
const sourceRate = (flow: WorkspaceFlow) => flow.running ? flow.edges.filter(edge => flow.nodes.find(node => node.id === edge.source)?.data.category === '数据源').reduce((sum, edge) => sum + (edge.data?.rate || 0), 0) : 0;
const runDuration = (seconds: number) => `${String(Math.floor(seconds / 3600)).padStart(2, '0')}:${String(Math.floor(seconds / 60) % 60).padStart(2, '0')}:${String(seconds % 60).padStart(2, '0')}`;

export default function App() {
  const [workspace, setWorkspace] = useState<Workspace>(loadWorkspace);
  const [page, setPage] = useState<Page>('flows');
  const [activeId, setActiveId] = useState('');
  const [initialNodeId, setInitialNodeId] = useState<string>();
  const [versionFilter, setVersionFilter] = useState('');
  const [dialog, setDialog] = useState<'new' | 'connection' | 'help' | null>(null);
  const [versionDetail, setVersionDetail] = useState<FlowVersion | null>(null);
  const [newName, setNewName] = useState('');
  const [connectionName, setConnectionName] = useState('');
  const [connectionKind, setConnectionKind] = useState<NodeKind>('mysql');
  const [connectionTable, setConnectionTable] = useState('');
  const [connectionFlow, setConnectionFlow] = useState('');
  const [toast, setToast] = useState('');
  const toastTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const storageFailed = useRef(false);
  const apiReady = useRef(false);
  const [backendConnected, setBackendConnected] = useState(false);
  const notify = useCallback((message: string) => { setToast(message); clearTimeout(toastTimer.current); toastTimer.current = setTimeout(() => setToast(''), 3500); }, []);
  useEffect(() => () => clearTimeout(toastTimer.current), []);
  useEffect(() => {
    let cancelled = false;
    (async () => {
      if (!(await isApiAvailable()) || cancelled) return;
      try {
        let flows = await listFlows();
        if (!flows.length) {
          const local = loadWorkspace();
          flows = await Promise.all(local.flows.map(flow => createFlowApi(flow)));
        }
        const versions = (await Promise.all(flows.map(flow => listVersions(flow.id)))).flat();
        if (!cancelled) {
          apiReady.current = true;
          setBackendConnected(true);
          setWorkspace(current => ({ ...current, flows: flows.map(flow => ({ ...flow, logs: current.flows.find(item => item.id === flow.id)?.logs || [] })), versions: versions.length ? versions : current.versions }));
        }
      } catch { if (!cancelled) setBackendConnected(false); }
    })();
    return () => { cancelled = true; };
  }, []);

  useEffect(() => {
    try { localStorage.setItem(workspaceKey, JSON.stringify(workspace)); storageFailed.current = false; }
    catch { if (!storageFailed.current) notify('浏览器存储不可用，当前修改仅保留在本次会话'); storageFailed.current = true; }
  }, [workspace, notify]);

  // In list views, keep simulated task counters moving. The open editor handles its own flow.
  useEffect(() => {
    const interval = setInterval(() => setWorkspace(current => {
      let changed = false;
      const flows = current.flows.map(flow => {
        if (!flow.running || (page === 'editor' && flow.id === activeId)) return flow;
        changed = true;
        return {...flow, elapsed: flow.elapsed + 1, edges: advanceEdges(flow.nodes, flow.edges)};
      });
      return changed ? {...current, flows} : current;
    }), 1000);
    return () => clearInterval(interval);
  }, [page, activeId]);

  const onDraft = useCallback((id: string, draft: FlowDraft) => setWorkspace(current => ({...current, flows: current.flows.map(flow => flow.id === id ? {...flow, ...draft} : flow)})), []);
  const onSave = useCallback(async (id: string, draft: FlowDraft) => {
    let savedVersion: FlowVersion | null = null;
    if (apiReady.current) { try { await updateFlowApi({ id, name: draft.name, nodes: draft.nodes, edges: draft.edges }); savedVersion = await createVersionApi(id); } catch { setBackendConnected(false); } }
    setWorkspace(current => ({ ...current, flows: current.flows.map(flow => flow.id === id ? {...flow, ...draft} : flow), versions: [savedVersion || { id: createId('version'), flowId: id, name: draft.name, revision: Math.max(0, ...current.versions.filter(v => v.flowId === id).map(v => v.revision)) + 1, savedAt: draft.savedAt, nodes: structuredClone(draft.nodes), edges: structuredClone(draft.edges) }, ...current.versions] }));
  }, []);
  const navigate = (next: Page) => { setPage(next); setVersionFilter(''); };
  const openFlow = (id: string, nodeId?: string) => { setActiveId(id); setInitialNodeId(nodeId); setPage('editor'); };
  const showVersions = (id: string) => { setVersionFilter(id); setPage('versions'); };
  const activeFlow = workspace.flows.find(flow => flow.id === activeId);
  const connectionRows: ConnectionRow[] = workspace.flows.flatMap(flow => flow.nodes.filter(node => node.data.category !== '数据处理').map(node => ({ id: `${flow.id}:${node.id}`, node, flow })));
  const info = page === 'editor' ? pageInfo.flows : pageInfo[page];
  const Icon = info.icon;
  const flowOptions = workspace.flows.map(flow => ({value: flow.id, label: flow.name}));
  const runningCount = workspace.flows.filter(flow => flow.running).length;

  const createFlow = () => {
    if (!newName.trim()) return;
    const date = new Date().toISOString();
    const flow: WorkspaceFlow = { id: createId('flow'), name: newName.trim(), nodes: [], edges: [], createdAt: date, updatedAt: date, savedAt: '', running: false, elapsed: 0, dirty: true, logs: [{time: clockTime(), level: 'info', source: '工作空间', message: '新数据流已创建'}] };
    const persist = async () => {
      let next = flow;
      if (apiReady.current) { try { next = await createFlowApi(flow); } catch { setBackendConnected(false); } }
      setWorkspace(current => ({...current, flows: [next, ...current.flows]}));
      setDialog(null); setNewName(''); openFlow(next.id); notify('数据流已创建，添加节点开始编排');
    };
    void persist();
  };
  const toggleFlow = (flow: WorkspaceFlow) => {
    if (!flow.running && (!flow.nodes.length || !flow.edges.length)) { notify('请先进入编排页添加节点并连接数据流'); return; }
    setWorkspace(current => ({...current, flows: current.flows.map(item => item.id === flow.id ? {...item, running: !item.running, logs: [{time: clockTime(), level: item.running ? 'warning' as const : 'success' as const, source: '调度服务', message: item.running ? '流程已暂停' : '流程已启动'}, ...item.logs].slice(0, 100)} : item)}));
    notify(flow.running ? '流程已暂停' : '流程已开始模拟运行');
  };
  const addConnection = () => {
    const flow = workspace.flows.find(f => f.id === connectionFlow);
    const item = catalog.find(c => c.kind === connectionKind);
    if (!flow || !item || !connectionName.trim()) return;
    const node: FlowNode = {id: createId(connectionKind), type: 'processor', position: {x: 50, y: Math.max(0, ...flow.nodes.map(n => n.position.y)) + 200}, data: {kind: connectionKind, label: connectionName.trim(), subtitle: item.subtitle, category: item.category, table: connectionTable.trim(), batch: 1000, enabled: true}};
    setWorkspace(current => ({...current, flows: current.flows.map(f => f.id === flow.id ? {...f, nodes: [...f.nodes, node], dirty: true, updatedAt: new Date().toISOString()} : f)}));
    setDialog(null); notify('数据连接已添加，可进入所属流程编排');
  };
  const restoreVersion = (version: FlowVersion) => {
    const date = new Date().toISOString();
    const restore = async () => {
      if (apiReady.current) { try { await updateFlowApi({ id: version.flowId, name: version.name, nodes: version.nodes, edges: version.edges }); } catch { setBackendConnected(false); } }
      setWorkspace(current => ({...current, flows: current.flows.map(flow => flow.id === version.flowId ? {...flow, name: version.name, nodes: structuredClone(version.nodes), edges: structuredClone(version.edges), running: false, dirty: true, updatedAt: date, logs: [{time: clockTime(), level: 'info' as const, source: '版本管理', message: `已恢复版本 v${version.revision}，流程保持暂停`}, ...flow.logs].slice(0, 100)} : flow)}));
    };
    void restore();
    setVersionDetail(null); openFlow(version.flowId); notify(`已恢复 v${version.revision}，保存后将生成新版本`);
  };

  return <div className="app-shell">
    <aside className="sidebar simplified-sidebar">
      <a href="#" className="brand" onClick={event => {event.preventDefault(); navigate('flows');}}><span className="brand-mark"><span/><span/><span/></span><span>tap<span className="brand-light">flow</span><i/></span></a>
      <div className="workspace-select"><span className="workspace-avatar">T</span><span>默认工作空间<small>Workspace</small></span><ChevronDown size={14}/></div>
      <div className="nav-caption">工作空间 <span>WORKSPACE</span></div>
      <nav className="main-nav">{(Object.keys(pageInfo) as Exclude<Page, 'editor'>[]).map(key => {const NavIcon = pageInfo[key].icon; return <button title={pageInfo[key].title} key={key} className={page === key || (page === 'editor' && key === 'flows') ? 'active' : ''} onClick={() => navigate(key)}><NavIcon size={18}/><span>{pageInfo[key].title}</span>{key === 'flows' && <span className="nav-count">{String(workspace.flows.length).padStart(2, '0')}</span>}</button>;})}</nav>
    </aside>
    <main className="main-content">
      <header className="topbar"><div className="breadcrumbs"><span>工作空间</span><ChevronRight size={14}/><strong>{info.title}</strong>{page === 'editor' && <><ChevronRight size={14}/><span>{activeFlow?.name}</span></>}</div><div className="topbar-actions"><span className="environment"><i/>{backendConnected ? '后端已连接' : '本地降级模式'}</span><span className="topbar-separator"/><button className="topbar-help" onClick={() => setDialog('help')}>使用指南<ArrowUpRight size={13}/></button><span className="top-avatar">L</span></div></header>
      {page === 'editor' && activeFlow ? <ReactFlowProvider key={activeFlow.id}><FlowEditor flow={activeFlow} initialNodeId={initialNodeId} onBack={() => navigate('flows')} onDraft={onDraft} onSave={onSave} onVersions={() => showVersions(activeFlow.id)}/></ReactFlowProvider> : <section className="management-page">
        <div className="management-heading"><div><span className="eyebrow">{info.english}</span><div className="management-title"><span><Icon size={23}/></span><h1>{info.title}</h1></div><p>{info.subtitle}</p></div><div className="management-heading-actions">{page === 'flows' ? <button className="button button-primary" onClick={() => {setNewName(''); setDialog('new');}}><Plus size={16}/>新建数据流</button> : page === 'connections' ? <button className="button button-primary" disabled={!workspace.flows.length} onClick={() => {setConnectionFlow(workspace.flows[0]?.id || ''); setConnectionName(''); setConnectionTable(''); setConnectionKind('mysql'); setDialog('connection');}}><Plus size={16}/>添加连接</button> : <span className="demo-pill"><Radio size={13}/>{page === 'monitoring' ? '模拟指标 · 实时更新' : '每次保存，生成一个版本'}</span>}</div></div>
        <div className="list-statistics">
          {page === 'flows' && <><ListStat label="全部数据流" value={workspace.flows.length} icon={<Workflow size={19}/>} note="集中管理，按需编排"/><ListStat label="正在运行" value={runningCount} icon={<Activity size={19}/>} note="模拟任务持续运行" green/><ListStat label="数据连接" value={connectionRows.length} icon={<Database size={19}/>} note="连接数据源与目标"/></>}
          {page === 'connections' && <><ListStat label="全部连接" value={connectionRows.length} icon={<Database size={19}/>} note="统一查看连接配置"/><ListStat label="数据源" value={connectionRows.filter(r => r.node.data.category === '数据源').length} icon={<Radio size={19}/>} note="采集与读取业务数据" green/><ListStat label="数据目标" value={connectionRows.filter(r => r.node.data.category === '数据目标').length} icon={<ArrowRight size={19}/>} note="写入与分析数据"/></>}
          {page === 'monitoring' && <><ListStat label="运行中任务" value={runningCount} icon={<Activity size={19}/>} note="演示环境实时模拟" green/><ListStat label="累计读取" value={compact(workspace.flows.reduce((sum, flow) => sum + sourceTotal(flow), 0))} icon={<Database size={19}/>} note="记录 / 条"/><ListStat label="当前吞吐量" value={number(workspace.flows.reduce((sum, flow) => sum + sourceRate(flow), 0))} icon={<Radio size={19}/>} note="记录 / 秒"/></>}
          {page === 'versions' && <><ListStat label="已保存版本" value={workspace.versions.length} icon={<Layers size={19}/>} note="保留每一次配置快照"/><ListStat label="已归档数据流" value={new Set(workspace.versions.map(v => v.flowId)).size} icon={<GitBranch size={19}/>} note="按数据流管理历史" green/><ListStat label="最近保存" value={workspace.versions.length ? new Date(workspace.versions[0].savedAt).toLocaleTimeString('zh-CN', {hour: '2-digit', minute: '2-digit'}) : '—'} icon={<Clock3 size={19}/>} note={workspace.versions.length ? new Date(workspace.versions[0].savedAt).toLocaleDateString('zh-CN') : '保存流程后生成版本'}/></>}
        </div>
        {page === 'flows' && <ManagementTable key="flows" rows={workspace.flows} title="数据流列表" rowKey={flow => flow.id} searchText={flow => `${flow.name} ${flow.id}`} placeholder="搜索数据流名称或 ID" emptyText="还没有数据流" filters={[{key: 'status', label: '运行状态', options: statusOptions, value: flowStatus}]} columns={[
          {key: 'name', title: '数据流名称 / ID', render: flow => <div className="table-identity"><span className="table-icon"><Workflow size={19}/></span><div><button className="table-name" onClick={() => openFlow(flow.id)}>{flow.name}</button><small title={flow.id}>{flow.id}</small></div></div>},
          {key: 'status', title: '状态', render: flow => <FlowStatus flow={flow}/>},
          {key: 'nodes', title: '节点 / 连线', render: flow => <span className="table-number">{flow.nodes.length}<span> / </span>{flow.edges.length}</span>},
          {key: 'mode', title: '运行模式', render: () => <span className="table-mode"><Radio size={12}/>实时同步</span>},
          {key: 'date', title: '更新时间', render: flow => <span className="table-date">{formatDate(flow.updatedAt)}</span>},
          {key: 'actions', title: '操作', className: 'table-actions-cell', render: flow => <div className="table-actions"><button onClick={() => openFlow(flow.id)}>打开编排<ArrowUpRight size={12}/></button><button onClick={() => showVersions(flow.id)}>版本</button><button onClick={() => toggleFlow(flow)}>{flow.running ? '暂停' : '启动'}</button></div>},
        ]}/>}
        {page === 'connections' && <ManagementTable key="connections" rows={connectionRows} title="连接列表" rowKey={row => row.id} searchText={row => `${row.node.data.label} ${row.node.data.table} ${row.flow.name}`} placeholder="搜索连接名称、数据表或流程" emptyText="还没有数据连接" filters={[{key: 'kind', label: '连接类型', options: catalog.filter(c => c.category !== '数据处理').map(c => ({value: c.kind, label: c.name})), value: row => row.node.data.kind}, {key: 'flow', label: '所属流程', options: flowOptions, value: row => row.flow.id}]} columns={[
          {key: 'name', title: '连接名称', render: row => <div className="table-identity"><ConnectorIcon kind={row.node.data.kind} size={19}/><div><button className="table-name" onClick={() => openFlow(row.flow.id, row.node.id)}>{row.node.data.label}</button><small>{catalog.find(c => c.kind === row.node.data.kind)?.name}</small></div></div>},
          {key: 'category', title: '角色', render: row => <span className="table-role">{row.node.data.category}</span>},
          {key: 'table', title: '数据表 / Topic', render: row => <code className="table-code">{row.node.data.table || '待配置'}</code>},
          {key: 'flow', title: '所属流程', render: row => <button className="table-link muted" onClick={() => openFlow(row.flow.id)}>{row.flow.name}</button>},
          {key: 'status', title: '配置状态', render: row => <span className={`status-badge ${row.node.data.enabled ? '' : 'paused'}`}><i/>{row.node.data.enabled ? '已启用' : '已禁用'}</span>},
          {key: 'actions', title: '操作', className: 'table-actions-cell', render: row => <div className="table-actions"><button onClick={() => openFlow(row.flow.id, row.node.id)}>配置连接<ArrowUpRight size={12}/></button></div>},
        ]}/>}
        {page === 'monitoring' && <ManagementTable key="monitoring" rows={workspace.flows} title="运行任务" rowKey={flow => flow.id} searchText={flow => `${flow.name} ${flow.id}`} placeholder="搜索数据流名称或 ID" emptyText="还没有运行任务" filters={[{key: 'status', label: '运行状态', options: statusOptions, value: flowStatus}]} columns={[
          {key: 'name', title: '数据流名称', render: flow => <div className="table-identity"><span className="table-icon"><Activity size={18}/></span><div><button className="table-name" onClick={() => openFlow(flow.id)}>{flow.name}</button><small>{flow.logs[0]?.message || '等待运行'}</small></div></div>},
          {key: 'status', title: '运行状态', render: flow => <FlowStatus flow={flow}/>},
          {key: 'records', title: '累计读取 / 条', render: flow => <span className="table-number">{number(sourceTotal(flow))}</span>},
          {key: 'rate', title: '吞吐量 / 条·s⁻¹', render: flow => <span className="table-number green-text">{number(sourceRate(flow))}</span>},
          {key: 'duration', title: '运行时长', render: flow => <span className="table-number">{runDuration(flow.elapsed)}</span>},
          {key: 'actions', title: '操作', className: 'table-actions-cell', render: flow => <div className="table-actions"><button onClick={() => openFlow(flow.id)}>查看详情</button><button onClick={() => toggleFlow(flow)}>{flow.running ? <Pause size={12}/> : <Play size={12}/>} {flow.running ? '暂停' : '启动'}</button></div>},
        ]}/>}
        {page === 'versions' && <ManagementTable key={`versions-${versionFilter}`} rows={workspace.versions} title="历史版本" rowKey={version => version.id} searchText={version => `${version.name} v${version.revision} ${version.id}`} placeholder="搜索数据流名称或版本号" emptyText="还没有保存的版本" initialFilters={{flow: versionFilter}} filters={[{key: 'flow', label: '所属流程', options: flowOptions, value: version => version.flowId}]} columns={[
          {key: 'version', title: '版本', render: version => <div className="table-identity"><span className="table-icon"><GitBranch size={19}/></span><div><button className="table-name" onClick={() => setVersionDetail(version)}>v{version.revision}.0</button><small>配置快照</small></div></div>},
          {key: 'flow', title: '数据流名称', render: version => <button className="table-link muted" onClick={() => openFlow(version.flowId)}>{version.name}</button>},
          {key: 'nodes', title: '节点 / 连线', render: version => <span className="table-number">{version.nodes.length}<span> / </span>{version.edges.length}</span>},
          {key: 'date', title: '保存时间', render: version => <span className="table-date">{formatDate(version.savedAt)}</span>},
          {key: 'source', title: '保存方式', render: () => <span className="table-mode"><Save size={12}/>手动保存</span>},
          {key: 'actions', title: '操作', className: 'table-actions-cell', render: version => <div className="table-actions"><button onClick={() => setVersionDetail(version)}>查看版本</button><button onClick={() => setVersionDetail(version)}>恢复</button></div>},
        ]}/>}
        <div className="management-footnote"><span><span className="small-green-dot"/>工作空间草稿自动暂存</span><span>{page === 'connections' ? '连接配置为演示，尚未连接真实数据库' : page === 'versions' ? '版本快照保存在当前浏览器中' : '当前为本地演示环境，运行指标为模拟数据'}</span></div>
      </section>}
      <footer className="statusbar"><span><i className="small-green-dot"/>{backendConnected ? '后端服务已连接' : '本地降级模式'}<span className="footer-divider"/>TapFlow</span><span>TapFlow<span className="footer-divider"/>让数据，自由流动</span></footer>
    </main>
    {dialog === 'new' && <Dialog title="创建数据流" onClose={() => setDialog(null)}><form onSubmit={event => {event.preventDefault(); createFlow();}}><p className="modal-description">新的数据流将独立保存，你可以随时在列表中切换。</p><label className="form-label">流程名称<input autoFocus required maxLength={40} placeholder="例如：客户数据实时同步" value={newName} onChange={event => setNewName(event.target.value)}/></label><div className="modal-actions"><button className="button button-light" type="button" onClick={() => setDialog(null)}>取消</button><button className="button button-primary" disabled={!newName.trim()} type="submit">创建并编排<ArrowRight size={15}/></button></div></form></Dialog>}
    {dialog === 'connection' && <Dialog title="添加数据连接" onClose={() => setDialog(null)}><form onSubmit={event => {event.preventDefault(); addConnection();}}><p className="modal-description">配置一个数据源或目标，添加到指定数据流。</p><label className="form-label">连接名称<input autoFocus required maxLength={30} placeholder="例如：客户业务数据库" value={connectionName} onChange={event => setConnectionName(event.target.value)}/></label><label className="form-label">连接类型<select value={connectionKind} onChange={event => setConnectionKind(event.target.value as NodeKind)}>{catalog.filter(c => c.category !== '数据处理').map(c => <option key={c.kind} value={c.kind}>{c.name} · {c.category}</option>)}</select></label><label className="form-label">所属流程<select value={connectionFlow} onChange={event => setConnectionFlow(event.target.value)}>{flowOptions.map(option => <option value={option.value} key={option.value}>{option.label}</option>)}</select></label><label className="form-label">数据表 / Topic<input placeholder="schema.table 或 topic 名称" value={connectionTable} onChange={event => setConnectionTable(event.target.value)}/></label><div className="modal-actions"><button type="button" className="button button-light" onClick={() => setDialog(null)}>取消</button><button className="button button-primary" type="submit" disabled={!connectionName.trim() || !connectionFlow}><Plus size={14}/>添加连接</button></div></form></Dialog>}
    {dialog === 'help' && <Dialog title="从列表到编排，井然有序" onClose={() => setDialog(null)}><div className="guide-steps">{[{icon: Workflow, title: '管理数据流', text: '通过关键词与状态查询数据流，点击名称或「打开编排」进入完整流程。新建流程独立保存，不会覆盖已有流程。'}, {icon: Plus, title: '添加节点', text: '在编排页打开「添加节点」，点击组件或直接拖入画布。新增节点会自动选中，点击右侧配置即可编辑。'}, {icon: Activity, title: '观察与保存', text: '连线显示传输方向、累计条数和实时速率。运行监控可集中启动或暂停任务；保存流程后会生成历史版本。'}, {icon: FileClock, title: '查询与恢复', text: '四个管理页面均支持条件查询、重置和分页。版本记录中可查看配置快照并恢复，恢复的流程保持暂停。'}].map(step => <div className="guide-step" key={step.title}><span><step.icon size={20}/></span><div><h3>{step.title}</h3><p>{step.text}</p></div></div>)}</div><button className="button button-primary full-width" onClick={() => setDialog(null)}>开始使用<ArrowRight size={15}/></button></Dialog>}
    {versionDetail && <Dialog title={`版本 v${versionDetail.revision}.0`} onClose={() => setVersionDetail(null)}><p className="modal-description">{versionDetail.name}<br/>保存于 {formatDate(versionDetail.savedAt)}</p><div className="version-summary"><span><Workflow size={16}/>{versionDetail.nodes.length} 个节点</span><span><GitBranch size={16}/>{versionDetail.edges.length} 条连接</span></div><div className="version-node-list">{versionDetail.nodes.map(node => <div key={node.id}><ConnectorIcon kind={node.data.kind} size={17}/><span><strong>{node.data.label}</strong><small>{node.data.table || node.data.subtitle}</small></span><span className="table-role">{node.data.category}</span></div>)}{!versionDetail.nodes.length && <p>该版本为空白流程。</p>}</div><div className="info-note">恢复将替换此流程的当前草稿并暂停运行。已有历史版本会保留，保存后将生成新版本。</div><div className="modal-actions"><button className="button button-light" onClick={() => setVersionDetail(null)}>关闭</button><button className="button button-primary" onClick={() => restoreVersion(versionDetail)}><FileClock size={14}/>恢复此版本</button></div></Dialog>}
    {toast && <div role="status" className="toast"><span><Check size={14}/></span>{toast}<button title="关闭提示" onClick={() => setToast('')}><X size={14}/></button></div>}
  </div>;
}
function FlowStatus({flow}: {flow: WorkspaceFlow}) { const status = flowStatus(flow); return <span className={`status-badge ${status === 'running' ? '' : status === 'paused' ? 'paused' : 'draft'}`}><i/>{statusNames[status]}</span>; }
function ListStat({label, value, icon, note, green = false}: {label: string; value: number | string; icon: React.ReactNode; note: string; green?: boolean}) { return <div className={`list-stat ${green ? 'green' : ''}`}><span className="list-stat-icon">{icon}</span><div><span>{label}</span><strong>{value}</strong></div><small>{note}</small></div>; }
