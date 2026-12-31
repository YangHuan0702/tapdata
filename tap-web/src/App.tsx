import { lazy, Suspense, useCallback, useEffect, useState, useRef } from 'react';
import { ReactFlowProvider } from '@xyflow/react';
import {
  Activity,
  Database,
  LayoutDashboard,
  Workflow,
  Bell,
  Boxes,
  Plus,
  Star,
  Archive,
  Upload,
  Settings,
} from 'lucide-react';
import {
  components,
  connectionLocation,
  createFlow,
  exportGraph,
  getFlow,
  listConnections,
  message,
  metadata,
  request,
  send,
  statusNames,
  type DataConnection,
  type Summary,
  type Tables,
} from './api';
import { catalog, formatDate, createId, type WorkspaceFlow, type FlowNode } from './model';
import ConnectionDialog, { connectionNames } from './components/ConnectionDialog';
import Dialog from './components/Dialog';
const FlowEditor = lazy(() => import('./components/FlowEditor'));
import ManagementTable from './components/ManagementTable';
import Operations, { Badge } from './components/Operations';
import { ConnectorIcon } from './components/FlowElements';

const navigation = [
  { id: 'home', title: '工作台', icon: LayoutDashboard },
  { id: 'flows', title: '数据流', icon: Workflow },
  { id: 'connections', title: '数据连接', icon: Database },
  { id: 'templates', title: '流程模板', icon: Boxes },
  { id: 'runs', title: '运行监控', icon: Activity },
  { id: 'alerts', title: '告警管理', icon: Bell },
  { id: 'archive', title: '归档', icon: Archive },
  { id: 'settings', title: '工作区设置', icon: Settings },
];
const options = Object.entries(connectionNames).map(([value, label]) => ({ value, label }));
const kinds = (flow: Summary, role: string) => [
  ...new Set(
    components(flow)
      .filter((n) => n.category === role)
      .map((n) => n.kind),
  ),
];
const titleOf = (kind: string) => catalog.find((c) => c.kind === kind)?.name || kind;
type Test = { id: string; tested_at: string; test_result: string };

export default function App() {
  const [route, setRoute] = useState(location.hash.slice(1) || 'flows');
  const [page, id] = route.split('/');
  const [flows, setFlows] = useState<Summary[]>([]);
  const [connections, setConnections] = useState<DataConnection[]>([]);
  const [tests, setTests] = useState<Test[]>([]);
  const [active, setActive] = useState<WorkspaceFlow>();
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');
  const [newName, setName] = useState('');
  const [creating, setCreating] = useState(false);
  const [editing, setEditing] = useState<DataConnection | null>();
  const [tables, setTables] = useState<Tables>();
  const [sort, setSort] = useState(sessionStorage.getItem('order') || 'updatedAt');
  const [stars, setStars] = useState<string[]>(JSON.parse(localStorage.getItem('stars') || '[]'));
  const [selected, setSelected] = useState<string[]>([]);
  const [busy, setBusy] = useState(false);
  const [retry, setRetry] = useState(0);
  const [loaded, setLoaded] = useState(false);
  const [filter, setFilter] = useState(sessionStorage.getItem('flowFilter') || '');
  const [folder, setFolder] = useState(sessionStorage.getItem('flowFolder') || '');
  const upload = useRef<HTMLInputElement>(null);
  const refresh = useCallback(() => {
    setError('');
    setRetry((n) => n + 1);
  }, []);
  const fail = (e: unknown) => setError(message(e));
  useEffect(() => {
    const change = () => {
      setRoute(location.hash.slice(1) || 'flows');
      setSelected([]);
      setError('');
    };
    window.addEventListener('hashchange', change);
    return () => window.removeEventListener('hashchange', change);
  }, []);
  useEffect(() => {
    let current = true;
    const handle = (e: unknown) => {
      if (current) fail(e);
    };
    function load() {
      request<Summary[]>('/flows/summary')
        .then((rows) => {
          if (current) {
            setFlows(rows);
            setLoaded(true);
          }
        })
        .catch(handle);
    }
    load();
    listConnections()
      .then((rows) => {
        if (current) setConnections(rows);
      })
      .catch(handle);
    if (page === 'connections')
      request<Test[]>('/connections/checks')
        .then((rows) => {
          if (current) setTests(rows);
        })
        .catch(handle);
    const timer = setInterval(load, 15000);
    return () => {
      current = false;
      clearInterval(timer);
    };
  }, [retry, page]);
  useEffect(() => {
    let current = true;
    if (page === 'edit' && id)
      getFlow(id)
        .then((flow) => {
          if (current) setActive(flow);
        })
        .catch((e) => {
          if (current) fail(e);
        });
    else setActive(undefined);
    return () => {
      current = false;
    };
  }, [id, page, retry]);
  useEffect(() => {
    const timer = setTimeout(() => setNotice(''), 3500);
    return () => clearTimeout(timer);
  }, [notice]);
  const open = (key: string) => {
    location.hash = 'edit/' + key;
  };
  async function perform(action: () => Promise<unknown>, note = '操作完成') {
    if (busy) return;
    setBusy(true);
    setError('');
    try {
      await action();
      setNotice(note);
      refresh();
    } catch (e) {
      fail(e);
    } finally {
      setBusy(false);
    }
  }
  async function create(name: string, nodes: FlowNode[] = [], edges: WorkspaceFlow['edges'] = []) {
    const flow = await createFlow({ name, nodes, edges });
    setCreating(false);
    open(flow.id);
  }
  async function importFile(file: File) {
    const input = JSON.parse(await file.text());
    const { nodes, edges } = input.graphDefinition || input;
    if (
      !Array.isArray(nodes) ||
      !Array.isArray(edges) ||
      nodes.some(
        (n) =>
          !catalog.some((c) => c.kind === n.data?.kind) ||
          !Number.isFinite(n.position?.x) ||
          !Number.isFinite(n.position?.y) ||
          typeof n.id !== 'string' ||
          typeof n.data?.label !== 'string' ||
          typeof n.data?.table !== 'string' ||
          !['数据源', '数据处理', '数据目标'].includes(n.data.category),
      )
    )
      throw Error('请使用 TapFlow 导出的文件');
    for (const n of nodes) {
      if (
        ['filter', 'transform'].includes(n.data.kind) ||
        connections.some((c) => c.id === n.data.connectionId && c.kind === n.data.kind)
      )
        continue;
      const choices = connections.filter((c) => c.kind === n.data.kind);
      if (!choices.length) throw Error('请先创建 ' + titleOf(n.data.kind) + ' 连接');
      const found = choices.find((c) => c.name === n.data.label) || choices[0];
      const name = prompt(
        '为 ' + n.data.label + ' 选择连接，输入名称 ' + choices.map((c) => c.name).join('、'),
        found.name,
      );
      const match = choices.find((c) => c.name === name);
      if (!match) throw Error('未选择匹配的连接');
      n.data.connectionId = match.id;
    }
    await create(input.name || '导入流程', nodes, edges);
  }
  async function action(row: Summary, op: string) {
    const path = '/flows/' + row.id;
    if (op === 'delete' && !confirm('永久删除 ' + row.name + ' 及所有版本和执行记录？')) return;
    if (op === 'archive' && !confirm('归档 ' + row.name + ' 并暂停调度？')) return;
    if (
      op === 'run' &&
      !confirm('运行已发布的 v' + row.revision + '？数据库和 Kafka 追加写入，文件覆盖同名目标。')
    )
      return;
    await perform(async () => {
      if (op === 'delete') return send(path, undefined, 'DELETE');
      if (op === 'archive' || op === 'restore')
        return send(path + '/archive?value=' + (op === 'archive'), undefined, 'PUT');
      if (op === 'run') return send(path + '/run');
      if (op === 'pause')
        return send(path + '/pause?value=' + (row.status !== 'PAUSED'), undefined, 'PUT');
      const source = await getFlow(row.id);
      if (op === 'copy') return create(source.name.slice(0, 115) + ' 副本', source.nodes, source.edges);
      if (op === 'export') return exportGraph(source);
      const value = prompt(
        op === 'rename' ? '流程名称' : '文件夹 / 标签',
        op === 'rename' ? source.name : row.description || '',
      );
      if (value === null) return;
      await send(
        path,
        {
          name: op === 'rename' ? value.trim() : source.name,
          description: op === 'folder' ? value : row.description,
          expectedUpdatedAt: source.updatedAt,
          graphDefinition: { schemaVersion: 1, nodes: source.nodes, edges: source.edges },
        },
        'PUT',
      );
    });
  }
  function template(kind: 'filter' | 'transform') {
    const source = connections[0],
      target = connections[1] || source;
    if (!source) {
      setEditing(null);
      return;
    }
    const nodes: FlowNode[] = [source, { name: titleOf(kind), kind, id: undefined }, target].map(
      (item, i) => ({
        id: createId(),
        type: 'processor',
        position: { x: i * 300, y: 120 },
        data: {
          kind: item.kind,
          label: item.name,
          subtitle: titleOf(item.kind),
          connectionId: item.id,
          category: ['数据源', '数据处理', '数据目标'][i],
          table: '',
          fileFormat: 'CSV',
          batch: 1000,
          enabled: true,
        },
      }),
    );
    perform(() =>
      create(
        titleOf(kind) + '模板',
        nodes,
        nodes
          .slice(1)
          .map((n, i) => ({
            id: createId(),
            source: nodes[i].id,
            target: n.id,
            type: 'dataflow',
            data: { label: '数据传输' },
          })),
      ),
    );
  }
  const current = navigation.find((n) => n.id === page) || navigation[1];
  const rows = flows
    .filter((f) => f.archived === (page === 'archive'))
    .sort((a, b) =>
      sort === 'name'
        ? a.name.localeCompare(b.name)
        : sort === 'createdAt'
          ? b.createdAt.localeCompare(a.createdAt)
          : b.updatedAt.localeCompare(a.updatedAt),
    );
  const visible =
    page === 'archive'
      ? rows
      : rows.filter(
          (f) =>
            (!filter || (filter === 'stars' ? stars.includes(f.id) : f.status === filter)) &&
            (!folder || f.description === folder),
        );
  const references = (c: DataConnection) =>
    flows.filter((f) => components(f).some((n) => n.connectionId === c.id));
  const feedback = (
    <>
      {error && (
        <div className="issue" role="alert">
          {error} <button onClick={refresh}>重试加载</button>
          <button onClick={() => setError('')}>关闭</button>
        </div>
      )}
      {notice && (
        <div className="toast" role="status">
          {notice}
        </div>
      )}
    </>
  );
  const dialog = editing !== undefined && (
    <ConnectionDialog
      initial={editing || undefined}
      onClose={() => setEditing(undefined)}
      onCreated={(connection) => {
        setConnections((old) => [...old.filter((c) => c.id !== connection.id), connection]);
        setEditing(undefined);
        setNotice('连接已保存');
        if (page !== 'edit') refresh();
      }}
    />
  );
  if (page === 'edit')
    return (
      <div className="app-shell studio">
        {feedback}
        {active?.id === id && active ? (
          <Suspense fallback={<p>加载编排…</p>}>
            <ReactFlowProvider key={id}>
              <FlowEditor
                flow={active}
                connections={connections}
                onBack={() => (location.hash = 'flows')}
                onConnection={() => setEditing(null)}
                summary={flows.find((f) => f.id === id)}
                refresh={refresh}
              />
            </ReactFlowProvider>
          </Suspense>
        ) : (
          <a href="#flows">返回数据流列表</a>
        )}
        {dialog}
      </div>
    );
  return (
    <div className="app-shell console">
      <aside className="sidebar simplified-sidebar">
        <a href="#home" className="brand">
          <span className="brand-mark">
            <span />
            <span />
            <span />
          </span>
          <span>
            tap<span className="brand-light">flow</span>
            <i />
          </span>
        </a>
        <nav className="main-nav">
          {navigation.map(({ id: key, title, icon: Icon }, i) => (
            <div key={key}>
              {[1, 4, 6].includes(i) && (
                <div className="nav-caption">{i === 1 ? '数据开发' : i === 4 ? '运维中心' : '管理'}</div>
              )}
              <button
                title={title}
                className={page === key ? 'active' : ''}
                onClick={() => (location.hash = key)}
              >
                <Icon size={18} />
                <span>{title}</span>
              </button>
            </div>
          ))}
        </nav>
      </aside>
      <main className="main-content">
        <section className="management-page">
          <div className="management-heading">
            <div className="management-title">
              <h1>{current.title}</h1>
            </div>
            <div className="actions">
              {page === 'flows' && (
                <>
                  <input
                    hidden
                    type="file"
                    accept=".json"
                    ref={upload}
                    onChange={(e) => {
                      const file = e.target.files?.[0];
                      if (file) perform(() => importFile(file));
                      e.target.value = '';
                    }}
                  />
                  <button className="button button-light" onClick={() => upload.current?.click()}>
                    <Upload size={15} />
                    导入 JSON
                  </button>
                  <button
                    className="button button-primary"
                    onClick={() => {
                      setName('');
                      setCreating(true);
                    }}
                  >
                    <Plus size={15} />
                    新建数据流
                  </button>
                </>
              )}
              {page === 'connections' && (
                <button className="button button-primary" onClick={() => setEditing(null)}>
                  添加连接
                </button>
              )}
            </div>
          </div>
          {feedback}
          {page === 'home' && (
            <section className="recents">
              <h3>最近编辑</h3>
              {rows.slice(0, 5).map((f) => (
                <a key={f.id} href={'#edit/' + f.id}>
                  {f.name}
                </a>
              ))}
              <a href="#flows">全部数据流 →</a>
            </section>
          )}
          {['home', 'runs', 'alerts'].includes(page) && (
            <Operations key={page} home={page === 'home'} alerts={page === 'alerts'} refresh={refresh} />
          )}
          {page === 'templates' && (
            <div className="summary-cards">
              {(['filter', 'transform'] as const).map((kind) => (
                <button key={kind} onClick={() => template(kind)}>
                  数据源 → {titleOf(kind)} → 数据目标
                  <b>{connections.length ? '使用模板' : '先创建连接'}</b>
                </button>
              ))}
            </div>
          )}
          {page === 'settings' && (
            <section className="recents">
              <h3>当前工作区</h3>
              <p>
                {flows.length} 个数据流 · {connections.length} 个连接
              </p>
              <label>
                草稿自动保存间隔{' '}
                <select
                  defaultValue={localStorage.getItem('delay') || '2'}
                  onChange={(e) => localStorage.setItem('delay', e.target.value)}
                >
                  {[1, 2, 5, 10].map((v) => (
                    <option key={v} value={v}>
                      {v} 秒
                    </option>
                  ))}
                </select>
              </label>
            </section>
          )}
          {!loaded && !error && <p>正在加载工作区…</p>}
          {loaded && ['flows', 'archive'].includes(page) && (
            <>
              {page === 'flows' && (
                <div className="summary-cards">
                  {['', 'RUNNING', 'FAILED', 'stars'].map((key, i) => (
                    <button
                      key={key}
                      className={filter === key ? 'chosen' : ''}
                      onClick={() => {
                        setFilter(key);
                        sessionStorage.setItem('flowFilter', key);
                      }}
                    >
                      {['全部流程', '运行中', '执行失败', '我的收藏'][i]}
                      <b>
                        {
                          rows.filter(
                            (f) => !key || (key === 'stars' ? stars.includes(f.id) : f.status === key),
                          ).length
                        }
                      </b>
                    </button>
                  ))}
                </div>
              )}
              <ManagementTable
                key={page}
                title={page === 'flows' ? '数据流列表' : '已归档流程'}
                rows={visible}
                rowKey={(f) => f.id}
                searchText={(f) => f.name + ' ' + f.id + ' ' + f.description}
                placeholder="流程名称、标签或 ID"
                emptyText="没有符合条件的数据流"
                action={
                  <div className="actions">
                    {selected.length > 0 && page === 'flows' && (
                      <select
                        value=""
                        onChange={(e) => {
                          const op = e.target.value;
                          if (!confirm('确认批量操作选中的 ' + selected.length + ' 个流程？')) return;
                          perform(async () => {
                            const results = await Promise.allSettled(
                              selected.map((key) =>
                                send(
                                  '/flows/' + key + '/' + op,
                                  undefined,
                                  op === 'run' ? 'POST' : 'PUT',
                                ),
                              ),
                            );
                            const failed = selected.filter((_, i) => results[i].status === 'rejected');
                            setSelected(failed);
                            refresh();
                            if (failed.length) throw Error(failed.length + ' 个流程未完成，已保留选中');
                          });
                        }}
                      >
                        <option value="" disabled>
                          批量操作 ({selected.length})
                        </option>
                        <option value="run">运行已发布版本</option>
                        <option value="pause?value=true">暂停调度</option>
                        <option value="archive?value=true">归档</option>
                      </select>
                    )}
                    <select
                      value={folder}
                      onChange={(e) => {
                        setFolder(e.target.value);
                        sessionStorage.setItem('flowFolder', e.target.value);
                      }}
                    >
                      <option value="">全部文件夹</option>
                      {[...new Set(rows.map((f) => f.description).filter(Boolean))].map((v) => (
                        <option key={v}>{v}</option>
                      ))}
                    </select>
                    <select
                      value={sort}
                      onChange={(e) => {
                        setSort(e.target.value);
                        sessionStorage.setItem('order', e.target.value);
                      }}
                    >
                      <option value="updatedAt">最近更新</option>
                      <option value="createdAt">最近创建</option>
                      <option value="name">名称排序</option>
                    </select>
                  </div>
                }
                filters={[
                  {
                    key: 'status',
                    label: '状态',
                    options: Object.entries(statusNames).map(([value, label]) => ({ value, label })),
                    value: (f) => f.status,
                  },
                  ...['数据源', '数据目标'].map((role) => ({
                    key: role,
                    label: role,
                    options,
                    value: (f: Summary) => kinds(f, role),
                  })),
                ]}
                columns={[
                  {
                    key: 'name',
                    title: '数据流',
                    render: (f) => (
                      <div className="identity">
                        {!f.archived && (
                          <>
                            <input
                              type="checkbox"
                              aria-label={'选择' + f.name}
                              checked={selected.includes(f.id)}
                              onChange={(e) =>
                                setSelected(
                                  e.target.checked
                                    ? [...selected, f.id]
                                    : selected.filter((x) => x !== f.id),
                                )
                              }
                            />
                            <button
                              title="收藏"
                              onClick={() => {
                                const next = stars.includes(f.id)
                                  ? stars.filter((x) => x !== f.id)
                                  : [...stars, f.id];
                                setStars(next);
                                localStorage.setItem('stars', JSON.stringify(next));
                              }}
                            >
                              <Star size={15} fill={stars.includes(f.id) ? '#ffa928' : 'none'} />
                            </button>
                          </>
                        )}
                        <div>
                          <button className="table-name" onClick={() => open(f.id)}>
                            {f.name}
                          </button>
                          <small>{f.description || formatDate(f.updatedAt)}</small>
                        </div>
                      </div>
                    ),
                  },
                  ...['数据源', '数据目标'].map((role) => ({
                    key: role,
                    title: role,
                    render: (f: Summary) => kinds(f, role).map(titleOf).join(' / ') || '—',
                  })),
                  { key: 'state', title: '状态', render: (f) => <Badge status={f.status} /> },
                  {
                    key: 'schedule',
                    title: '调度 / 最近运行',
                    render: (f) => (
                      <div>
                        {f.streaming ? '实时 · 持续运行' : (f.minutes ? f.minutes + ' 分钟' : f.revision ? '手动' : '—') +
                          (components(f).some((n) => n.increment)
                            ? ' · 增量'
                            : f.revision
                              ? ' · 全量'
                              : '')}
                        <small>{formatDate(f.lastRun || '')}</small>
                      </div>
                    ),
                  },
                  {
                    key: 'action',
                    title: '操作',
                    render: (f) => (
                      <div className="table-actions">
                        {f.archived ? (
                          <>
                            <button onClick={() => action(f, 'restore')}>还原</button>
                            <button onClick={() => action(f, 'delete')}>删除</button>
                          </>
                        ) : (
                          <>
                            <button onClick={() => open(f.id)}>编辑</button>
                            {f.revision && (
                              <button onClick={() => action(f, f.status === 'PAUSED' ? 'pause' : 'run')}>
                                {f.status === 'PAUSED' ? '恢复' : '运行'}
                              </button>
                            )}
                            <select
                              aria-label="流程操作"
                              value=""
                              onChange={(e) => action(f, e.target.value)}
                            >
                              <option value="" disabled>
                                更多
                              </option>
                              <option value="copy">复制</option>
                              <option value="rename">重命名</option>
                              <option value="folder">移动到文件夹</option>
                              <option value="export">导出 JSON</option>
                              {f.revision && (
                                <option value="pause">
                                  {f.status === 'PAUSED' ? '恢复' : '暂停'}调度
                                </option>
                              )}
                              <option value="archive">归档</option>
                            </select>
                          </>
                        )}
                      </div>
                    ),
                  },
                ]}
              />
            </>
          )}
          {page === 'connections' && (
            <ManagementTable
              title="连接列表"
              rows={connections}
              rowKey={(c) => c.id}
              searchText={(c) => c.name + connectionLocation(c) + c.database}
              filters={[{ key: 'kind', label: '类型', options, value: (c) => c.kind }]}
              placeholder="搜索连接名称或位置"
              emptyText="还没有数据连接"
              columns={[
                {
                  key: 'name',
                  title: '名称',
                  render: (c) => (
                    <div className="identity">
                      <ConnectorIcon kind={c.kind} />
                      {c.name}
                      <small>{connectionNames[c.kind]}</small>
                    </div>
                  ),
                },
                {
                  key: 'location',
                  title: '位置',
                  render: (c) => (
                    <>
                      {connectionLocation(c)}
                      <small>
                        {c.database || c.region} {c.username}
                      </small>
                    </>
                  ),
                },
                {
                  key: 'status',
                  title: '最近测试',
                  render: (c) => {
                    const t = tests.find((t) => t.id === c.id);
                    return (
                      <>
                        {t?.test_result || '未测试'}
                        <small>{formatDate(t?.tested_at || '')}</small>
                      </>
                    );
                  },
                },
                {
                  key: 'flows',
                  title: '引用流程',
                  render: (c) => (
                    <details>
                      <summary>{references(c).length} 个</summary>
                      {references(c).map((f) => (
                        <a key={f.id} href={'#edit/' + f.id}>
                          {f.name}
                        </a>
                      ))}
                    </details>
                  ),
                },
                {
                  key: 'action',
                  title: '操作',
                  render: (c) => (
                    <div className="table-actions">
                      <button
                        disabled={busy}
                        onClick={() =>
                          perform(async () => {
                            const r = await send<{ error?: string }>('/connections/' + c.id + '/test');
                            refresh();
                            if (r.error) throw Error(r.error);
                          }, '连接正常')
                        }
                      >
                        测试
                      </button>
                      <button
                        onClick={() => {
                          if (
                            !references(c).length ||
                            confirm(
                              '将影响 ' +
                                references(c)
                                  .map((f) => f.name)
                                  .join('、') +
                                '，继续编辑？',
                            )
                          )
                            setEditing(c);
                        }}
                      >
                        编辑
                      </button>
                      <select
                        aria-label="连接操作"
                        value=""
                        onChange={(e) => {
                          if (e.target.value === 'copy')
                            setEditing({ ...c, id: '', name: c.name + ' 副本' });
                          else if (e.target.value === 'metadata')
                            perform(async () => setTables(await metadata(c.id)));
                          else if (confirm('删除连接 ' + c.name + '？'))
                            perform(() => send('/connections/' + c.id, undefined, 'DELETE'));
                        }}
                      >
                        <option value="" disabled>
                          更多
                        </option>
                        <option value="metadata">查看元数据</option>
                        <option value="copy">复制</option>
                        <option value="delete">删除</option>
                      </select>
                    </div>
                  ),
                },
              ]}
            />
          )}
        </section>
      </main>
      {dialog}
      {tables && (
        <Dialog title="连接元数据" onClose={() => setTables(undefined)}>
          {Object.entries(tables).map(([name, fields]) => (
            <details key={name}>
              <summary>{name}</summary>
              {fields.map((f) => (
                <p key={f.field}>
                  {f.field} · {f.dtype} {f.pk ? '主键' : ''}
                </p>
              ))}
            </details>
          ))}
          {!Object.keys(tables).length && '未发现可用对象'}
        </Dialog>
      )}
      {creating && (
        <Dialog title="创建数据流" onClose={() => setCreating(false)}>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              perform(() => create(newName.trim()));
            }}
          >
            <label className="form-label">
              流程名称
              <input
                autoFocus
                required
                maxLength={120}
                value={newName}
                onChange={(e) => setName(e.target.value)}
                placeholder="例如 订单实时同步"
              />
            </label>
            <div className="modal-actions">
              <button className="button button-primary" disabled={busy || !newName.trim()}>
                创建并编排
              </button>
            </div>
          </form>
        </Dialog>
      )}
    </div>
  );
}
