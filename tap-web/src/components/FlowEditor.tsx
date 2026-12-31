import ResourceFields from './ResourceFields';
import { plugins } from '../model';
import { useCallback, useEffect, useRef, useState } from 'react';
import {
  ReactFlow,
  Background,
  BackgroundVariant,
  MiniMap,
  useNodesState,
  useEdgesState,
  useReactFlow,
  addEdge,
  getOutgoers,
} from '@xyflow/react';
import type { Connection, NodeChange, EdgeChange } from '@xyflow/react';
import {
  ArrowLeft,
  ArrowRight,
  BookOpen,
  Check,
  Cloud,
  Download,
  Ellipsis,
  Hand,
  Maximize,
  MousePointer2,
  Plus,
  Redo2,
  Search,
  Settings2,
  SlidersHorizontal,
  Undo2,
  Workflow,
  X,
  ZoomIn,
  ZoomOut,
} from 'lucide-react';
import ProcessingRulesDialog from './ProcessingRulesDialog';
import SourceScopeDialog, { type SourceScope } from './SourceScopeDialog';
import { CanvasActions, ConnectorIcon, DataFlowEdge, ProcessorNode } from './FlowElements';
import { connectionLocation, type DataConnection } from '../api';
import { sourceScopeError, isFileKind, catalog, clockTime, createId } from '../model';
import type { FlowEdge, FlowNode, Log, NodeKind, WorkspaceFlow } from '../model';

const nodeTypes = { processor: ProcessorNode };
const edgeTypes = { dataflow: DataFlowEdge };
const canvasPadding = { top: '70px', bottom: '95px', left: '35px', right: '35px' } as const;

type NodeChoice = {
  id: string;
  kind: NodeKind;
  name: string;
  category: string;
  description: string;
  subtitle: string;
  connection?: DataConnection;
};

type Modal = 'help' | 'settings' | null;
type Snapshot = { nodes: FlowNode[]; edges: FlowEdge[]; name: string };

import {
  send,
  message,
  exportGraph,
  type FlowView,
  type Summary,
  type Report,
  type VersionView,
} from '../api';
import { layout, problems, graphOf } from '../graph';
import Dialog from './Dialog';
import History from './History';
import Inspector from './Inspector';
import Operations, { Results } from './Operations';

export default function FlowEditor({
  flow,
  connections,
  onConnection,
  onBack,
  summary,
  refresh,
}: {
  flow: WorkspaceFlow;
  connections: DataConnection[];
  onConnection: () => void;
  onBack: () => void;
  summary?: Summary;
  refresh: () => void;
}) {
  const key = 'tapflow:draft:' + flow.id;
  const [initial] = useState(() => {
    try {
      const draft = JSON.parse(localStorage.getItem(key) || 'null');
      if (draft && draft.expectedUpdatedAt === flow.updatedAt)
        return { ...flow, ...draft.graphDefinition, name: draft.name, dirty: true };
    } catch {
      /* storage unavailable */
    }
    return flow;
  });
  const [nodes, setNodes, onNodesChange] = useNodesState<FlowNode>(initial.nodes);
  const [edges, setEdges, onEdgesChange] = useEdgesState<FlowEdge>(initial.edges);
  const [flowName, setFlowName] = useState(initial.name);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [selectedEdgeId, setSelectedEdgeId] = useState<string | null>(null);
  const [modal, setModal] = useState<Modal>(null);
  const [pendingSource, setPendingSource] = useState<{
    item: NodeChoice;
    position?: { x: number; y: number };
  } | null>(null);
  const [nodeDialog, setNodeDialog] = useState<'rules' | 'scope' | null>(null);
  const [libraryOpen, setLibraryOpen] = useState(window.innerWidth > 1050);
  const [dirty, setDirty] = useState(initial.dirty);
  const [toast, setToast] = useState('');
  const [savedAt, setSavedAt] = useState(flow.savedAt);
  const [librarySearch, setLibrarySearch] = useState('');
  const [libraryCategory, setLibraryCategory] = useState('全部组件');
  const [menu, setMenu] = useState(false);
  const [panMode, setPanMode] = useState(false);
  const [zoom, setZoom] = useState(1);
  const [showMinimap, setShowMinimap] = useState(true);
  const [past, setPast] = useState<Snapshot[]>([]);
  const [future, setFuture] = useState<Snapshot[]>([]);
  const [logs, setLogs] = useState<Log[]>(flow.logs);
  const { fitView, zoomIn, zoomOut, screenToFlowPosition, setCenter, getZoom } = useReactFlow<
    FlowNode,
    FlowEdge
  >();
  const canvasRef = useRef<HTMLDivElement>(null);
  const modalRef = useRef<HTMLElement>(null);
  const toastTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const selected = nodes.find((n) => n.id === selectedId);
  const selectedEdge = edges.find((e) => e.id === selectedEdgeId);
  const notify = useCallback((message: string) => {
    setToast(message);
    clearTimeout(toastTimer.current);
    toastTimer.current = setTimeout(() => setToast(''), 3200);
  }, []);
  const log = useCallback(
    (message: string, source = '流程引擎', level: Log['level'] = 'info') =>
      setLogs((old) => [{ time: clockTime(), message, source, level }, ...old].slice(0, 100)),
    [],
  );
  const remember = useCallback(() => {
    setPast((old) =>
      [...old, { nodes: structuredClone(nodes), edges: structuredClone(edges), name: flowName }].slice(
        -25,
      ),
    );
    setFuture([]);
    setDirty(true);
  }, [nodes, edges, flowName]);

  const [panel, setPanel] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const [saving, setSaving] = useState(false);
  const [streaming, setStreaming] = useState(false);
  const [publishForm, setPublishForm] = useState<{ run: boolean; existing?: string }>();
  const [note, setNote] = useState<string>();
  const [history, setHistory] = useState(false);
  const [report, setReport] = useState<Report>();
  const [reportSource, setReportSource] = useState('');
  const [reportFocus, setReportFocus] = useState<string | null>(null);
  const [inspector, setInspector] = useState(window.innerWidth > 1150);
  const [context, setContext] = useState<{ x: number; y: number }>();
  const [insert, setInsert] = useState<FlowEdge>();
  const [from, setFrom] = useState('');
  const [width, setWidth] = useState(310);
  const [height, setHeight] = useState(280);
  const [search, setSearch] = useState('');
  const [version, setVersion] = useState<number>();
  const [guides, setGuides] = useState<{ x?: number; y?: number }>({});
  const [storageWarning, setStorageWarning] = useState('');
  const { flowToScreenPosition } = useReactFlow();
  const stamp = useRef(flow.updatedAt);
  const latest = useRef('');
  const pending = useRef(Promise.resolve());
  const path = '/flows/' + flow.id;

  const issues = problems(nodes, edges, connections);
  const graph = graphOf(nodes, edges);
  const content = JSON.stringify({ name: flowName, graphDefinition: graph });
  latest.current = content;
  const snapshot = useRef(content);
  const saveDraft = useCallback(
    (data: string, versionNote?: string) => {
      const task = pending.current.then(async () => {
        const body = { ...JSON.parse(data), expectedUpdatedAt: stamp.current, note: versionNote };
        if (!body.name.trim()) throw Error('请填写流程名称');
        setSaving(true);
        try {
          const result =
            versionNote === undefined
              ? { flow: await send<FlowView>(path, body, 'PUT'), version: undefined }
              : await send<{ flow: FlowView; version: VersionView }>(path + '/snapshot', body);
          stamp.current = result.flow.updatedAt;
          snapshot.current = data;
          setSavedAt(stamp.current);
          if (result.version) {
            setVersion(result.version.revision);
            log('已保存 v' + result.version.revision, '版本记录', 'success');
            notify('已保存版本 v' + result.version.revision);
          }
          setError('');
          if (data === latest.current) setDirty(false);
          try {
            const cached = JSON.parse(localStorage.getItem(key) || 'null');
            if (cached && cached.expectedUpdatedAt === body.expectedUpdatedAt) {
              if (
                data === latest.current &&
                JSON.stringify({ name: cached.name, graphDefinition: cached.graphDefinition }) === data
              )
                localStorage.removeItem(key);
              else if (
                JSON.stringify({ name: cached.name, graphDefinition: cached.graphDefinition }) ===
                latest.current
              )
                localStorage.setItem(
                  key,
                  JSON.stringify({ ...cached, expectedUpdatedAt: stamp.current }),
                );
            }
          } catch {
            setStorageWarning('浏览器无法保存恢复副本');
          }
          return result.version;
        } finally {
          setSaving(false);
        }
      });
      pending.current = task.then(
        () => {},
        (e) => setError(message(e)),
      );
      return task;
    },
    [key, path, notify, log],
  );
  useEffect(() => {
    try {
      if (initial.dirty) notify('已恢复本地草稿');
      else if (localStorage.getItem(key)) setStorageWarning('本机有较早的草稿，服务端内容已更新');
    } catch {
      setStorageWarning('浏览器无法保存恢复副本');
    }
  }, [initial, notify, key]);
  useEffect(() => {
    if (!dirty) return;
    try {
      localStorage.setItem(
        key,
        JSON.stringify({ ...JSON.parse(content), expectedUpdatedAt: stamp.current }),
      );
    } catch {
      setStorageWarning('浏览器无法保存恢复副本');
    }
    let delay = 2;
    try {
      delay = Number(localStorage.getItem('delay') || 2);
    } catch {
      /* default interval */
    }
    const timer = setTimeout(() => {
      saveDraft(content).catch(() => {});
    }, delay * 1000);
    const warn = (e: BeforeUnloadEvent) => {
      e.preventDefault();
      e.returnValue = true;
    };
    window.addEventListener('beforeunload', warn);
    return () => {
      clearTimeout(timer);
      window.removeEventListener('beforeunload', warn);
    };
  }, [dirty, content, key, saveDraft]);
  const save = useCallback(() => setNote(''), []);
  async function flush() {
    await pending.current;
    if (dirty || snapshot.current !== latest.current) await saveDraft(latest.current);
  }
  async function leave() {
    try {
      await flush();
      onBack();
    } catch {
      if (confirm('保存失败，仅保留本地恢复副本并返回？')) onBack();
    }
  }
  async function showVersions() {
    try {
      await flush();
      setHistory(true);
    } catch {
      /* inline error */
    }
  }
  function focus(id: string) {
    const n = nodes.find((n) => n.id === id);
    if (!n) {
      setError('当前草稿中找不到该节点');
      return;
    }
    setSelectedId(id);
    setSelectedEdgeId(null);
    setInspector(true);
    if (innerWidth <= 1050) setLibraryOpen(false);
    setCenter(n.position.x + 110, n.position.y + 75, { duration: 250, zoom: 1 });
  }
  async function inspect(preview = false) {
    setPanel(preview ? '数据预览' : '配置检查');
    setReport(undefined);
    setReportSource(content);
    setReportFocus(selectedId);
    if (!preview && issues.length) return;
    setBusy(true);
    try {
      const result = await send<Report>(
        '/inspect/' + (preview ? 'preview?focus=' + encodeURIComponent(selectedId || '') : 'validate'),
        graph,
      );
      setReport(result);
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }
  async function publish(run = false, existing?: string) {
    if (!existing && issues.length) {
      setReport(undefined);
      setPanel('配置检查');
      return;
    }
    setHistory(false);
    setStreaming(!!summary?.streaming);
    setPublishForm({ run, existing });
  }
  async function confirmPublish(form: FormData) {
    const minutes = streaming ? '0' : String(form.get('minutes'));
    if (!publishForm) return;
    const { run, existing } = publishForm;
    setPublishForm(undefined);
    if (!/^\d+$/.test(minutes) || Number(minutes) > 525600) {
      setError('调度间隔应为 0 到 525600 分钟');
      return;
    }
    setBusy(true);
    setHistory(false);
    setError('');
    try {
      const id = existing || (await saveDraft(content, '发布快照'))?.id;
      const result = await send<Report>(
        path + '/publish?version=' + id + '&minutes=' + minutes + '&start=' + run +
          '&streaming=' + streaming + '&taskMemory=' + form.get('taskMemory') +
          '&resources=' + encodeURIComponent(String(form.get('resources'))),
      );
      setReport(result);
      setReportSource(content);
      if (result.error) {
        setPanel('配置检查');
        return;
      }
      if (run) {
        setPanel('运行日志');
      }
      notify(run ? '已加入执行队列' : '已发布');
      refresh();
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }
  function resize(axis: 'x' | 'y') {
    const update = (event: PointerEvent) =>
      axis === 'x'
        ? setWidth(Math.max(250, Math.min(innerWidth * 0.55, innerWidth - event.clientX)))
        : setHeight(Math.max(120, Math.min(innerHeight * 0.65, innerHeight - event.clientY)));
    window.addEventListener('pointermove', update);
    window.addEventListener('pointerup', () => window.removeEventListener('pointermove', update), {
      once: true,
    });
  }
  function duplicate() {
    const group = selected?.selected
      ? nodes.filter((n) => n.selected)
      : selected
        ? [selected]
        : nodes.filter((n) => n.selected);
    if (!group.length) return;
    remember();
    const ids = new Map(group.map((n) => [n.id, createId('node')]));
    setNodes((ns) => [
      ...ns.map((n) => ({ ...n, selected: false })),
      ...group.map((n) => ({
        ...n,
        id: ids.get(n.id)!,
        selected: true,
        position: { x: n.position.x + 40, y: n.position.y + 200 },
        data: { ...n.data, label: n.data.label + ' 副本' },
      })),
    ]);
    setEdges((es) => [
      ...es,
      ...es
        .filter((e) => ids.has(e.source) && ids.has(e.target))
        .map((e) => ({ ...e, id: createId(), source: ids.get(e.source)!, target: ids.get(e.target)! })),
    ]);
    setSelectedId(ids.get(group[0].id)!);
  }
  function align() {
    remember();
    setNodes(layout(nodes, edges));
    setTimeout(() => fitView({ padding: canvasPadding, maxZoom: 1, duration: 250 }), 50);
  }
  function chooseInsert(edge?: FlowEdge, source = '') {
    setInsert(edge);
    setFrom(source);
    setLibraryCategory(edge ? '数据处理' : '全部组件');
    setLibrarySearch('');
    setLibraryOpen(true);
  }
  useEffect(() => () => clearTimeout(toastTimer.current), []);
  useEffect(() => {
    if (!modal) return;
    const previous = document.activeElement as HTMLElement | null;
    const dialog = modalRef.current;
    const focusables = () =>
      dialog?.querySelectorAll<HTMLElement>(
        'button:not(:disabled),input:not(:disabled),select:not(:disabled),[tabindex="0"]',
      );
    const timer = setTimeout(() => {
      if (!dialog?.contains(document.activeElement)) focusables()?.[0]?.focus();
    }, 0);
    const trap = (event: KeyboardEvent) => {
      if (event.key !== 'Tab') return;
      const items = focusables();
      if (!items?.length) return;
      const first = items[0],
        last = items[items.length - 1];
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      }
      if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    dialog?.addEventListener('keydown', trap);
    return () => {
      clearTimeout(timer);
      dialog?.removeEventListener('keydown', trap);
      previous?.focus();
    };
  }, [modal]);
  useEffect(() => {
    if (selectedId && !nodes.some((n) => n.id === selectedId)) setSelectedId(null);
  }, [nodes, selectedId]);

  useEffect(() => {
    const handler = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key === 's') {
        event.preventDefault();
        if (!document.querySelector('[aria-modal="true"]')) save();
      }
      if (event.key === 'Escape') {
        setModal(null);
        setMenu(false);
        setContext(undefined);
        setFrom('');
        setInsert(undefined);
      }
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, [save]);
  const undo = () => {
    const snap = past.at(-1);
    if (!snap) return;
    setFuture((f) => [...f, { nodes, edges, name: flowName }]);
    setPast((p) => p.slice(0, -1));
    setNodes(snap.nodes);
    setEdges(snap.edges);
    setFlowName(snap.name);
    setDirty(true);
  };
  const redo = () => {
    const snap = future.at(-1);
    if (!snap) return;
    setPast((p) => [...p, { nodes, edges, name: flowName }]);
    setFuture((f) => f.slice(0, -1));
    setNodes(snap.nodes);
    setEdges(snap.edges);
    setFlowName(snap.name);
    setDirty(true);
  };
  const handleNodesChange = (changes: NodeChange<FlowNode>[]) => {
    if (changes.some((c) => c.type === 'remove')) remember();
    if (changes.some((c) => c.type === 'position')) setDirty(true);
    onNodesChange(changes);
  };
  const handleEdgesChange = (changes: EdgeChange<FlowEdge>[]) => {
    if (changes.some((c) => c.type === 'remove')) remember();
    onEdgesChange(changes);
  };
  const validConnection = (connection: Connection | FlowEdge) => {
    if (
      connection.source === connection.target ||
      edges.some((e) => e.source === connection.source && e.target === connection.target)
    )
      return false;
    const target = nodes.find((n) => n.id === connection.target);
    if (!target) return false;
    const visited = new Set<string>();
    const cycle = (node: FlowNode): boolean => {
      if (node.id === connection.source) return true;
      if (visited.has(node.id)) return false;
      visited.add(node.id);
      return getOutgoers(node, nodes, edges).some(cycle);
    };
    return !cycle(target);
  };
  const connect = (connection: Connection) => {
    const source = nodes.find((n) => n.id === connection.source);
    if (source && sourceScopeError(source.data)) {
      setSelectedId(source.id);
      setSelectedEdgeId(null);
      setNodeDialog('scope');
      return;
    }
    remember();
    setEdges((es) => addEdge({ ...connection, type: 'dataflow', data: { label: '数据传输' } }, es));
    log('已创建新的节点连接', '编排画布');
  };
  const addNode = (item: NodeChoice, position?: { x: number; y: number }, scope?: SourceScope) => {
    if (item.category === '数据源' && !scope) {
      setPendingSource({ item, position });
      return;
    }
    const { kind, connection } = item;
    const box = canvasRef.current?.getBoundingClientRect();
    const center = box
      ? screenToFlowPosition({ x: box.x + box.width / 2, y: box.y + box.height / 2 })
      : { x: 210, y: 180 };
    const left = nodes.find((n) => n.id === (insert?.source || from));
    const location = left
      ? { x: left.position.x + 320, y: left.position.y }
      : position || { x: center.x - 113, y: center.y - 78 };
    if (!position && !left) {
      for (
        let i = 0;
        i < 20 &&
        nodes.some(
          (n) => Math.abs(n.position.x - location.x) < 230 && Math.abs(n.position.y - location.y) < 170,
        );
        i++
      ) {
        location.x += 45;
        location.y += 95;
      }
    }
    const id = createId(kind);
    remember();
    setNodes((ns) => [
      ...ns.map((n) => ({ ...n, selected: false })),
      {
        id,
        type: 'processor',
        selected: true,
        position: location,
        data: {
          kind,
          fileFormat: isFileKind(kind) ? 'CSV' : undefined,
          connectionId: connection?.id,
          label: item.name,
          subtitle: item.subtitle,
          category: item.category,
          table: '',
          batch: 1000,
          enabled: true,
          ...scope,
        },
      },
    ]);
    if (left) {
      const link = (source: string, target: string): FlowEdge => ({
        id: createId(),
        source,
        target,
        type: 'dataflow',
        data: { label: '数据传输' },
      });
      const next = [...edges.filter((e) => e.id !== insert?.id), link(left.id, id)];
      if (insert) next.push(link(id, insert.target));
      setEdges(next);
      setNodes((ns) => layout(ns, next));
      setInsert(undefined);
      setFrom('');
      setTimeout(() => fitView({ padding: canvasPadding, maxZoom: 1 }), 60);
    }
    setSelectedId(id);
    setSelectedEdgeId(null);
    setInspector(true);
    if (innerWidth <= 1050) setLibraryOpen(false);
    setPanMode(false);
    if (!position && !left)
      setCenter(location.x + 113, location.y + 78, { zoom: Math.max(0.8, getZoom()), duration: 300 });
    notify(`已添加 ${item.name}，拖动端口可连接节点`);
    log(`添加节点：${item.name}`, '编排画布');
  };
  const updateNode = (data: Partial<FlowNode['data']>) => {
    remember();
    setNodes((ns) => ns.map((n) => (n.id === selectedId ? { ...n, data: { ...n.data, ...data } } : n)));
  };
  const deleteSelection = () => {
    remember();
    if (selectedId) {
      setNodes((ns) => ns.filter((n) => n.id !== selectedId));
      setEdges((es) => es.filter((e) => e.source !== selectedId && e.target !== selectedId));
      log(`已删除节点：${selected?.data.label}`, '编排画布');
      setSelectedId(null);
    } else if (selectedEdgeId) {
      setEdges((es) => es.filter((e) => e.id !== selectedEdgeId));
      setSelectedEdgeId(null);
    }
    notify('已删除，可通过撤销恢复');
  };
  const connectionRole = from || libraryCategory === '数据目标' ? '数据目标' : '数据源';
  const nodeChoices: NodeChoice[] = [
    ...connections.filter(c => catalog.some(item => item.kind === c.kind)).map((connection) => {
      const connector = catalog.find((item) => item.kind === connection.kind)!;
      return {
        id: connection.id,
        kind: connection.kind,
        name: connection.name,
        category: connectionRole,
        subtitle: `${connector.name} · ${connectionRole}`,
        description: `${connectionRole} · ${connector.name} · ${connectionLocation(connection)}`,
        connection,
      };
    }),
    ...catalog
      .filter((item) => item.category === '数据处理')
      .map((item) => ({ ...item, id: item.kind })),
  ];
  const filteredCatalog = nodeChoices.filter(
    (c) =>
      (!insert || c.category === '数据处理') &&
      (libraryCategory === '全部组件' || c.category === libraryCategory) &&
      `${c.name} ${c.description}`.toLowerCase().includes(librarySearch.toLowerCase()),
  );
  const chosen = nodes.filter((n) => n.selected);
  const point = flowToScreenPosition({ x: guides.x || 0, y: guides.y || 0 });
  return (
    <div
      className="flow-detail"
      onClick={() => {
        setContext(undefined);
        setMenu(false);
      }}
    >
      <header className="studio-bar">
        <button title="返回数据流列表" onClick={leave}>
          <ArrowLeft size={18} />
        </button>
        <input
          aria-label="流程名称"
          maxLength={120}
          value={flowName}
          onChange={(e) => {
            remember();
            setFlowName(e.target.value);
          }}
        />
        <small className="saved">
          <Cloud size={15} />{' '}
          {saving
            ? '保存中'
            : dirty
              ? '待保存'
              : (initial.dirty || savedAt !== flow.createdAt ? '已保存 ' : '已创建 ') +
                new Date(savedAt).toLocaleTimeString('zh-CN', { hour12: false })}
        </small>
        <div className="actions">
          <button className="button" onClick={showVersions}>
            版本记录 {version ? 'v' + version : ''}
          </button>
          <button className="button" disabled={busy} onClick={() => inspect()}>
            校验 {issues.length || ''}
          </button>
          <button className="button button-light" disabled={saving || busy} onClick={save}>
            保存版本
          </button>
          <button className="button button-light" disabled={busy} onClick={() => publish()}>
            发布
          </button>
          <button className="button button-primary" disabled={busy} onClick={() => publish(true)}>
            发布并运行
          </button>
          <div className="menu-wrap">
            <button
              title="更多操作"
              onClick={(e) => {
                e.stopPropagation();
                setMenu(!menu);
              }}
            >
              <Ellipsis size={19} />
            </button>
            {menu && (
              <div className="dropdown">
                <button onClick={() => exportGraph({ name: flowName, nodes, edges })}>
                  <Download size={15} />
                  导出流程 JSON
                </button>
                <button onClick={() => setModal('settings')}>
                  <Settings2 size={15} />
                  画布设置
                </button>
                <button onClick={() => setModal('help')}>
                  <BookOpen size={15} />
                  操作指南
                </button>
              </div>
            )}
          </div>
        </div>
      </header>
      {storageWarning && (
        <div className="issue">
          {storageWarning}
          <button
            onClick={() => {
              const cached = JSON.parse(localStorage.getItem(key) || 'null');
              if (cached) exportGraph({ name: cached.name, ...cached.graphDefinition });
            }}
          >
            导出本地副本
          </button>
          <button onClick={() => setStorageWarning('')}>关闭</button>
        </div>
      )}
      {error && (
        <div className="issue" role="alert">
          {error}
          <button onClick={() => saveDraft(content).catch(() => {})}>重试保存</button>
          <button onClick={() => setError('')}>关闭</button>
        </div>
      )}
      <div className="editor-workspace">
        {libraryOpen && (
          <section className="node-library" aria-label="节点组件库">
            <div className="node-library-heading">
              <div>
                <strong>添加节点</strong>
                <span>点击添加，或拖入画布</span>
              </div>
              <button
                title="关闭组件库"
                onClick={() => {
                  setLibraryOpen(false);
                  setInsert(undefined);
                  setFrom('');
                }}
              >
                <X size={16} />
              </button>
            </div>
            {(insert || from) && (
              <button className="button" onClick={() => chooseInsert()}>
                取消插入
              </button>
            )}
            <div className="search-field">
              <Search size={14} />
              <input
                aria-label="搜索节点"
                placeholder="搜索组件…"
                value={librarySearch}
                onChange={(e) => setLibrarySearch(e.target.value)}
              />
            </div>
            <div className="library-tabs">
              {['全部组件', '数据源', '数据处理', '数据目标'].map((c) => (
                <button
                  className={libraryCategory === c ? 'active' : ''}
                  onClick={() => setLibraryCategory(c)}
                  key={c}
                >
                  {c === '全部组件' ? '全部' : c}
                </button>
              ))}
            </div>
            <div className="node-library-list">
              {filteredCatalog.map((c) => (
                <button
                  key={c.id}
                  className="library-node"
                  draggable
                  onDragStart={(e) => {
                    e.dataTransfer.setData('application/tapflow', c.id);
                    e.dataTransfer.effectAllowed = 'copy';
                  }}
                  onClick={() => addNode(c)}
                >
                  <ConnectorIcon kind={c.kind} size={19} />
                  <span>
                    <strong>{c.name}</strong>
                    <small>{c.description}</small>
                  </span>
                  <Plus size={14} />
                </button>
              ))}
            </div>
            {filteredCatalog.length === 0 && (
              <p className="empty-search">没有匹配的节点。可在「数据连接」中先添加连接。</p>
            )}
            <button className="button button-light" onClick={onConnection}>
              ＋ 新建连接
            </button>
          </section>
        )}
        <div className="canvas" ref={canvasRef}>
          <div className="quickbar">
            {!libraryOpen && (
              <button onClick={() => chooseInsert()}>
                <Plus size={15} />
                添加节点
              </button>
            )}
            <button onClick={align}>自动布局</button>
            <input
              placeholder="查找节点或分组"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
            {search && (
              <div className="matches">
                {nodes
                  .filter((n) => (n.data.label + ' ' + (n.data.group || '')).includes(search))
                  .map((n) => (
                    <button
                      key={n.id}
                      onClick={() => {
                        focus(n.id);
                        setSearch('');
                      }}
                    >
                      {n.data.label}
                    </button>
                  ))}
              </div>
            )}
            {chosen.length > 1 && (
              <>
                <button onClick={duplicate}>复制 {chosen.length} 项</button>
                <button
                  onClick={() => {
                    const group = prompt('分组名称');
                    if (group !== null) {
                      remember();
                      setNodes((ns) =>
                        ns.map((n) => (n.selected ? { ...n, data: { ...n.data, group } } : n)),
                      );
                    }
                  }}
                >
                  分组
                </button>
              </>
            )}
            <button onClick={() => setInspector(!inspector)}>
              {inspector ? '收起属性' : '展开属性'}
            </button>
            <button
              title="全屏"
              onClick={() =>
                document.fullscreenElement
                  ? document.exitFullscreen()
                  : document.documentElement.requestFullscreen()
              }
            >
              <Maximize size={15} />
            </button>
          </div>
          <CanvasActions.Provider
            value={{
              menu: (id, x, y) => {
                setSelectedId(id);
                setSelectedEdgeId(null);
                setContext({ x, y });
              },
              insert: (id) => chooseInsert(edges.find((e) => e.id === id)),
            }}
          >
            <ReactFlow
              nodes={nodes}
              edges={edges}
              onNodesChange={handleNodesChange}
              onEdgesChange={handleEdgesChange}
              nodeTypes={nodeTypes}
              edgeTypes={edgeTypes}
              onConnect={connect}
              isValidConnection={validConnection}
              onNodeClick={(_, node) => {
                setInspector(true);
                setSelectedId(node.id);
                setSelectedEdgeId(null);
              }}
              onEdgeClick={(_, edge) => {
                setSelectedEdgeId(edge.id);
                setSelectedId(null);
              }}
              onPaneClick={() => {
                setSelectedId(null);
                setSelectedEdgeId(null);
                setMenu(false);
              }}
              onNodeDragStart={remember}
              onNodeContextMenu={(e, n) => {
                e.preventDefault();
                setSelectedId(n.id);
                setContext({ x: e.clientX, y: e.clientY });
              }}
              onConnectEnd={(_, state) => {
                if (!state.toNode && state.fromHandle?.type === 'source' && state.fromNode)
                  chooseInsert(undefined, state.fromNode.id);
              }}
              onNodeDrag={(_, n) => {
                const others = nodes.filter((o) => o.id !== n.id);
                setGuides({
                  x: others.find((o) => Math.abs(o.position.x - n.position.x) < 5)?.position.x,
                  y: others.find((o) => Math.abs(o.position.y - n.position.y) < 5)?.position.y,
                });
              }}
              onNodeDragStop={() => setGuides({})}
              snapToGrid
              snapGrid={[10, 10]}
              fitView
              fitViewOptions={{ padding: canvasPadding, minZoom: 0.3, maxZoom: 1.1 }}
              minZoom={0.3}
              maxZoom={1.6}
              onMove={(_, viewport) => setZoom(viewport.zoom)}
              panOnDrag={panMode ? true : [1, 2]}
              selectionOnDrag={!panMode}
              nodesDraggable={!panMode}
              deleteKeyCode={modal || nodeDialog || history ? null : ['Backspace', 'Delete']}
              onDragOver={(e) => {
                e.preventDefault();
                e.dataTransfer.dropEffect = 'copy';
              }}
              onDrop={(e) => {
                e.preventDefault();
                const item = filteredCatalog.find(
                  (c) => c.id === e.dataTransfer.getData('application/tapflow'),
                );
                if (item) addNode(item, screenToFlowPosition({ x: e.clientX, y: e.clientY }));
              }}
            >
              <Background variant={BackgroundVariant.Dots} gap={18} size={1} color="#d4d8de" />
              {showMinimap && (
                <MiniMap
                  position="bottom-right"
                  nodeColor={(node) =>
                    ({
                      s3: '#739868',
                      local: '#c29b61',
                      mysql: '#86acdd',
                      mariadb: '#52a39d',
                      kafka: '#b3a0d2',
                      filter: '#8a9fbe',
                      transform: '#d3b481',
                      postgres: '#89a9d3',
                      warehouse: '#d4bc76',
                    } as Record<string,string>)[node.data.kind as NodeKind] || '#86acdd'
                  }
                  maskColor="rgba(241,245,249,.72)"
                  nodeStrokeWidth={0}
                  pannable
                  zoomable
                />
              )}
            </ReactFlow>
          </CanvasActions.Provider>
          {guides.x !== undefined && (
            <i
              className="guide vertical"
              style={{ left: point.x - (canvasRef.current?.getBoundingClientRect().left || 0) }}
            />
          )}
          {guides.y !== undefined && (
            <i
              className="guide horizontal"
              style={{ top: point.y - (canvasRef.current?.getBoundingClientRect().top || 0) }}
            />
          )}
          {!nodes.length && (
            <div className="empty-canvas">
              <Workflow size={28} />
              <h2>从数据源开始</h2>
              <p>将组件拖到画布，连接节点两侧的端口</p>
              <button
                className="button button-primary"
                onClick={() => (connections.length ? chooseInsert() : onConnection())}
              >
                {connections.length ? '添加节点' : '新建连接'}
              </button>
            </div>
          )}
          <div className="canvas-tools">
            <button
              title="选择模式"
              className={!panMode ? 'selected' : ''}
              onClick={() => setPanMode(false)}
            >
              <MousePointer2 size={17} />
            </button>
            <button
              title="拖动画布"
              className={panMode ? 'selected' : ''}
              onClick={() => setPanMode(true)}
            >
              <Hand size={17} />
            </button>
            <i />
            <button title="撤销" onClick={undo} disabled={!past.length}>
              <Undo2 size={16} />
            </button>
            <button title="重做" onClick={redo} disabled={!future.length}>
              <Redo2 size={16} />
            </button>
            <i />
            <button title="缩小" onClick={() => zoomOut()}>
              <ZoomOut size={17} />
            </button>
            <span className="zoom-value">{Math.round(zoom * 100)}%</span>
            <button title="放大" onClick={() => zoomIn()}>
              <ZoomIn size={17} />
            </button>
            <i />
            <button title="适应画布" onClick={() => fitView({ padding: canvasPadding, duration: 400 })}>
              <Maximize size={16} />
            </button>
          </div>
        </div>
        {inspector && (
          <aside className="inspector" style={{ width }}>
            <div className="resize-x" onPointerDown={() => resize('x')} />
            <div className="inspector-header">
              <span>
                <SlidersHorizontal size={16} />
                {selected ? '节点配置' : selectedEdge ? '连接详情' : '流程概览'}
              </span>
              <button aria-label="收起属性" onClick={() => setInspector(false)}>
                <X size={16} />
              </button>
            </div>
            <div className="inspector-scroll">
              {selected ? (
                <Inspector
                  key={selected.id}
                  data={selected.data}
                  connections={connections}
                  locked={edges.some((e) => e.source === selectedId || e.target === selectedId)}
                  update={updateNode}
                  scope={() => setNodeDialog('scope')}
                  rules={() => setNodeDialog('rules')}
                  remove={deleteSelection}
                  duplicate={duplicate}
                  preview={() => inspect(true)}
                />
              ) : selectedEdge ? (
                <div className="inspector-section">
                  <button className="button button-light" onClick={() => chooseInsert(selectedEdge)}>
                    插入处理节点
                  </button>
                  <button className="button danger-outline" onClick={deleteSelection}>
                    删除连接
                  </button>
                </div>
              ) : (
                <div className="inspector-section overview">
                  <h3>{flowName}</h3>
                  <p>
                    {nodes.length} 个节点 · {edges.length} 条连线
                  </p>
                  <p>
                    {summary?.revision ? '已发布 v' + summary.revision : '尚未发布'} ·{' '}
                    {summary?.streaming ? '实时同步' : summary?.minutes ? '每 ' + summary.minutes + ' 分钟' : '手动运行'}
                  </p>
                  {nodes.map((n) => (
                    <button key={n.id} onClick={() => focus(n.id)}>
                      <ConnectorIcon kind={n.data.kind} />
                      {n.data.label}
                    </button>
                  ))}
                </div>
              )}
            </div>
          </aside>
        )}
      </div>
      <section className="dock" style={{ height: panel ? height : 43 }}>
        {panel && <div className="resize-y" onPointerDown={() => resize('y')} />}
        <div className="tabs">
          {['数据预览', '配置检查', '运行日志', '编辑记录'].map((tab) => (
            <button
              key={tab}
              className={tab === panel ? 'active' : ''}
              onClick={() =>
                tab === panel
                  ? setPanel('')
                  : tab === '数据预览'
                    ? inspect(true)
                    : tab === '配置检查'
                      ? inspect()
                      : setPanel(tab)
              }
            >
              {tab} {tab === '配置检查' && issues.length ? issues.length : ''}
            </button>
          ))}
        </div>
        {panel && (
          <div className="dock-content">
            {panel === '运行日志' ? (
              <Operations flow={flow.id} refresh={refresh} onFocus={focus} />
            ) : panel === '编辑记录' ? (
              <LogTable logs={logs} />
            ) : (
              <>
                {panel === '配置检查' &&
                  issues.map((issue, i) => (
                    <button key={i} className="problem" onClick={() => issue.id && focus(issue.id)}>
                      {issue.text} {issue.id ? ' · 定位节点' : ''}
                    </button>
                  ))}
                {busy ? (
                  '检查中…'
                ) : report &&
                  (reportSource !== content || (panel === '数据预览' && reportFocus !== selectedId)) ? (
                  <button className="button button-light" onClick={() => inspect(panel === '数据预览')}>
                    配置或选择已更改，刷新结果
                  </button>
                ) : (
                  report && (
                    <>
                      {report.message}
                      <Results report={report} onFocus={focus} />
                    </>
                  )
                )}
              </>
            )}
          </div>
        )}
      </section>
      {context && selected && (
        <div
          className="dropdown context"
          style={{
            left: Math.min(innerWidth - 170, context.x),
            top: Math.min(innerHeight - 240, context.y),
          }}
        >
          <button onClick={() => focus(selected.id)}>配置</button>
          <button
            onClick={() => {
              const v = prompt('节点名称', selected.data.label);
              if (v) updateNode({ label: v });
            }}
          >
            重命名
          </button>
          <button onClick={duplicate}>复制</button>
          <button onClick={() => updateNode({ enabled: !selected.data.enabled })}>
            {selected.data.enabled ? '禁用' : '启用'}
          </button>
          <button onClick={() => inspect(true)}>预览数据</button>
          <button onClick={deleteSelection}>删除</button>
        </div>
      )}
      {note !== undefined && (
        <Dialog title="保存版本" onClose={() => setNote(undefined)}>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              setNote(undefined);
              saveDraft(content, note).catch(() => {});
            }}
          >
            <label className="form-label">
              版本说明（可选）
              <input
                autoFocus
                value={note}
                maxLength={500}
                placeholder="例如 调整订单过滤条件"
                onChange={(e) => setNote(e.target.value)}
              />
            </label>
            <div className="modal-actions">
              <button className="button button-primary">确认保存</button>
            </div>
          </form>
        </Dialog>
      )}
      {publishForm && (
        <Dialog
          title={publishForm.run ? '发布并运行' : '发布流程'}
          onClose={() => setPublishForm(undefined)}
        >
          <form
            onSubmit={(e) => {
              e.preventDefault();
              confirmPublish(new FormData(e.currentTarget));
            }}
          >
            <p className="modal-description">
              {publishForm.existing ? '发布选中的历史版本' : '为当前草稿创建发布快照'} · {flowName}
            </p>
            <label className="form-label">
              运行模式
              <select value={streaming ? 'stream' : 'batch'} onChange={e => setStreaming(e.target.value === 'stream')}>
                <option value="batch">批量同步 · 手动或定时</option>
                <option value="stream">实时同步 · 持续运行</option>
              </select>
            </label>
            <ResourceFields summary={summary} streaming={streaming}
              parallel={!!publishForm.existing || nodes.some(n => n.data.enabled && n.data.category === '数据源' && plugins[n.data.kind]?.parallelSource)} />
            {streaming ? (
              <div className="info-note">
                选择一个源。MySQL 表先全量再跟踪增删改，Kafka 持续读取 JSON，PostgreSQL 仅轮询递增列。
                目标须为 MySQL 或 PostgreSQL 主键表，映射请保留主键。源删除或更新后不满足过滤条件时会删除目标行。
                启动后占用一个并发名额，其他任务可能排队。请在执行记录中停止。
              </div>
            ) : <>
            <label className="form-label">
              定时间隔（分钟）
              <input
                type="number"
                min={0}
                max={525600}
                required
                name="minutes"
                defaultValue={summary?.minutes || 0}
              />
              <small>填 0 仅手动运行。增量进度按版本保存，新版本从头读取。</small>
            </label>
            <div className="info-note">
              数据库和 Kafka 目标追加写入，文件目标覆盖同名文件。
              {publishForm.run ? '发布后立即执行一次。' : '定时任务在间隔结束后首次执行。'}
            </div>
            </>}
            <div className="modal-actions">
              <button className="button button-primary">
                {publishForm.run ? '确认发布并运行' : '确认发布'}
              </button>
            </div>
          </form>
        </Dialog>
      )}
      {history && (
        <History
          id={flow.id}
          expected={stamp.current}
          current={{ name: flowName, nodes, edges }}
          onClose={() => setHistory(false)}
          onRestore={(v) => {
            stamp.current = v.updatedAt;
            setNodes(v.graphDefinition.nodes || []);
            setEdges(v.graphDefinition.edges || []);
            setFlowName(v.name);
            setHistory(false);
            setDirty(false);
            snapshot.current = JSON.stringify({
              name: v.name,
              graphDefinition: graphOf(v.graphDefinition.nodes || [], v.graphDefinition.edges || []),
            });
            setPast([]);
            setFuture([]);
            setSavedAt(v.updatedAt);
            setSelectedId(null);
            refresh();
            notify('已备份草稿并恢复版本');
          }}
          onPublish={(v) => publish(false, v)}
        />
      )}
      {pendingSource && (
        <SourceScopeDialog
          data={{
            connectionId: pendingSource.item.connection?.id,
            kind: pendingSource.item.kind,
            label: pendingSource.item.name,
          }}
          onClose={() => setPendingSource(null)}
          onApply={(scope) => {
            addNode(pendingSource.item, pendingSource.position, scope);
            setPendingSource(null);
          }}
        />
      )}
      {selected && nodeDialog === 'scope' && (
        <SourceScopeDialog
          data={selected.data}
          onClose={() => setNodeDialog(null)}
          onApply={(scope) => {
            updateNode(scope);
            setNodeDialog(null);
          }}
        />
      )}
      {selected && nodeDialog === 'rules' && (
        <ProcessingRulesDialog
          data={selected.data}
          graph={graph}
          targets={nodes.filter((n) => edges.some((e) => e.target === n.id && e.source === selected.id))}
          inputs={nodes.filter((n) => edges.some((e) => e.source === n.id && e.target === selected.id))}
          onClose={() => setNodeDialog(null)}
          onApply={(rules, table) => {
            updateNode({ rules, table });
            setNodeDialog(null);
          }}
        />
      )}
      {modal && (
        <div
          className="modal-backdrop"
          onMouseDown={(e) => {
            if (e.target === e.currentTarget) setModal(null);
          }}
        >
          <section
            ref={modalRef}
            role="dialog"
            aria-modal="true"
            aria-labelledby="modal-title"
            className="modal"
          >
            <div className="modal-heading">
              <div>
                <span className="eyebrow">TAPFLOW WORKSPACE</span>
                <h2 id="modal-title">
                  {{ help: '从连接开始，让数据流动', settings: '画布设置' }[modal]}
                </h2>
              </div>
              <button className="icon-button" title="关闭弹窗" onClick={() => setModal(null)}>
                <X size={20} />
              </button>
            </div>
            {modal === 'help' && (
              <>
                <p className="modal-description">一个可视化的数据工作台，从数据采集到实时分析。</p>
                <div className="guide-steps">
                  {[
                    {
                      title: '添加与连接',
                      text: '点击左侧组件或将其拖入画布。从节点右侧端口拖到下一个节点的左侧端口，建立有向连接。',
                      icon: Plus,
                    },
                    {
                      title: '编排与配置',
                      text: '拖动节点调整布局。点击节点可修改名称、数据表和批次大小，也可以启用、禁用或复制节点。',
                      icon: SlidersHorizontal,
                    },
                    {
                      title: '保存你的工作',
                      text: '使用 Ctrl / ⌘ + S 保存版本，草稿自动保存。更多操作中可以导出 JSON。选中节点或连线，按 Delete 删除。',
                      icon: Cloud,
                    },
                  ].map((step, i) => (
                    <div className="guide-step" key={step.title}>
                      <span>
                        <step.icon size={20} />
                      </span>
                      <div>
                        <h3>
                          <small>0{i + 1}</small>
                          {step.title}
                        </h3>
                        <p>{step.text}</p>
                      </div>
                    </div>
                  ))}
                </div>
                <button className="button button-primary full-width" onClick={() => setModal(null)}>
                  开始编排
                  <ArrowRight size={15} />
                </button>
              </>
            )}
            {modal === 'settings' && (
              <>
                <p className="modal-description">调整画布显示设置。</p>
                <div className="setting-row">
                  <div>
                    <strong>显示画布缩略图</strong>
                    <p>快速定位与导航大型数据流</p>
                  </div>
                  <button
                    role="switch"
                    aria-checked={showMinimap}
                    aria-label="显示画布缩略图"
                    className={`toggle ${showMinimap ? 'on' : ''}`}
                    onClick={() => setShowMinimap((v) => !v)}
                  >
                    <span />
                  </button>
                </div>
                <button
                  className="button button-primary full-width"
                  onClick={() => {
                    setModal(null);
                    notify('工作空间设置已应用');
                  }}
                >
                  完成
                  <Check size={15} />
                </button>
              </>
            )}
          </section>
        </div>
      )}
      {toast && (
        <div role="status" className="toast">
          <span>
            <Check size={14} />
          </span>
          {toast}
          <button title="关闭提示" onClick={() => setToast('')}>
            <X size={14} />
          </button>
        </div>
      )}
    </div>
  );
}

function LogTable({ logs, compactView = false }: { logs: Log[]; compactView?: boolean }) {
  return (
    <div className={`log-table-wrap ${compactView ? 'compact-log' : ''}`}>
      <table className="log-table">
        <thead>
          <tr>
            <th>时间</th>
            <th>级别</th>
            <th>节点 / 服务</th>
            <th>事件详情</th>
          </tr>
        </thead>
        <tbody>
          {logs.map((l, i) => (
            <tr key={`${l.time}-${i}`}>
              <td className="mono">{l.time}</td>
              <td>
                <span className={`log-level ${l.level}`}>{l.level.toUpperCase()}</span>
              </td>
              <td>{l.source}</td>
              <td>{l.message}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
