import { useCallback, useEffect, useRef, useState } from 'react';
import { ReactFlow, Background, BackgroundVariant, MiniMap, useNodesState, useEdgesState, useReactFlow, addEdge, getOutgoers } from '@xyflow/react';
import type { Connection, NodeChange, EdgeChange } from '@xyflow/react';
import { Activity, ArrowLeft, ArrowDownToLine, ArrowRight, ArrowUpRight, BookOpen, Check, CheckCheck, Clock3, Cloud, Copy, Download, Ellipsis, GitBranch, Hand, Maximize, MousePointer2, PanelBottomClose, PanelBottomOpen, Pause, Play, Plus, Radio, Redo2, Search, Settings2, ShieldCheck, SlidersHorizontal, Trash2, Undo2, Workflow, X, Zap, ZoomIn, ZoomOut } from 'lucide-react';
import { ConnectorIcon, DataFlowEdge, ProcessorNode, Sparkline } from './FlowElements';
import { advanceEdges } from '../simulation';
import { catalog, clockTime, compact, createId, number } from '../model';
import type { FlowDraft, FlowEdge, FlowNode, Log, NodeKind, WorkspaceFlow } from '../model';

const nodeTypes = { processor: ProcessorNode };
const edgeTypes = { dataflow: DataFlowEdge };
const canvasPadding = {top:'70px',bottom:'95px',left:'35px',right:'35px'} as const;

type Modal = 'help' | 'settings' | null;
type Snapshot = {nodes: FlowNode[]; edges: FlowEdge[]; name: string};

export default function FlowEditor({flow, initialNodeId, onBack, onDraft, onSave, onVersions}: {
  flow: WorkspaceFlow; initialNodeId?: string; onBack: () => void;
  onDraft: (id: string, draft: FlowDraft) => void;
  onSave: (id: string, draft: FlowDraft) => void;
  onVersions: () => void;
}) {
  const [nodes,setNodes,onNodesChange] = useNodesState<FlowNode>(flow.nodes.map(node=>({...node,selected:node.id===initialNodeId})));
  const [edges,setEdges,onEdgesChange] = useEdgesState<FlowEdge>(flow.edges);
  const [flowName,setFlowName] = useState(flow.name);
  const [running,setRunning] = useState(flow.running);
  const [selectedId,setSelectedId] = useState<string|null>(initialNodeId || null);
  const [selectedEdgeId,setSelectedEdgeId] = useState<string|null>(null);
  const [modal,setModal] = useState<Modal>(null);
  const [libraryOpen,setLibraryOpen] = useState(false);
  const [updatedAt,setUpdatedAt] = useState(flow.updatedAt);
  const [monitorTab,setMonitorTab] = useState('overview');
  const [monitorOpen,setMonitorOpen] = useState(true);
  const [dirty,setDirty] = useState(flow.dirty);
  const [toast,setToast] = useState('');
  const [savedAt,setSavedAt] = useState(flow.savedAt);
  const [librarySearch,setLibrarySearch] = useState('');
  const [libraryCategory,setLibraryCategory] = useState('全部组件');
  const [menu,setMenu] = useState(false);
  const [panMode,setPanMode] = useState(false);
  const [zoom,setZoom] = useState(1);
  const [elapsed,setElapsed] = useState(flow.elapsed);
  const [tick,setTick] = useState(0);
  const [simulationSpeed,setSimulationSpeed] = useState(1);
  const [showMinimap,setShowMinimap] = useState(true);
  const [past,setPast] = useState<Snapshot[]>([]);
  const [future,setFuture] = useState<Snapshot[]>([]);
  const [logs,setLogs] = useState<Log[]>(flow.logs);
  const {fitView,zoomIn,zoomOut,screenToFlowPosition,setCenter,getZoom} = useReactFlow<FlowNode,FlowEdge>();
  const canvasRef = useRef<HTMLDivElement>(null);
  const modalRef = useRef<HTMLElement>(null);
  const toastTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const selected = nodes.find(n=>n.id===selectedId);
  const selectedEdge = edges.find(e=>e.id===selectedEdgeId);
  const notify = useCallback((message:string)=>{setToast(message);clearTimeout(toastTimer.current);toastTimer.current=setTimeout(()=>setToast(''),3200);},[]);
  const log = useCallback((message:string, source='流程引擎', level:Log['level']='info')=>setLogs(old=>[{time:clockTime(),message,source,level},...old].slice(0,100)),[]);
  const remember = useCallback(()=>{setPast(old=>[...old,{nodes:structuredClone(nodes),edges:structuredClone(edges),name:flowName}].slice(-25));setFuture([]);setDirty(true);setUpdatedAt(new Date().toISOString());},[nodes,edges,flowName]);

  useEffect(()=>{
    onDraft(flow.id,{name:flowName,nodes,edges,running,elapsed,logs,dirty,savedAt,updatedAt});
  },[flow.id,flowName,nodes,edges,running,elapsed,logs,dirty,savedAt,updatedAt,onDraft]);

  useEffect(()=>{
    if(!running)return;
    const interval=setInterval(()=>{
      setElapsed(v=>v+1);setTick(v=>v+1);
      setEdges(current=>advanceEdges(nodes,current,simulationSpeed));
    },1000);
    return ()=>clearInterval(interval);
  },[running,nodes,setEdges,simulationSpeed]);
  useEffect(()=>()=>clearTimeout(toastTimer.current),[]);
  useEffect(()=>{
    if(!modal)return;
    const previous=document.activeElement as HTMLElement|null;
    const dialog=modalRef.current;
    const focusables=()=>dialog?.querySelectorAll<HTMLElement>('button:not(:disabled),input:not(:disabled),select:not(:disabled),[tabindex="0"]');
    const timer=setTimeout(()=>{if(!dialog?.contains(document.activeElement))focusables()?.[0]?.focus();},0);
    const trap=(event:KeyboardEvent)=>{
      if(event.key!=='Tab')return;
      const items=focusables();if(!items?.length)return;
      const first=items[0],last=items[items.length-1];
      if(event.shiftKey&&document.activeElement===first){event.preventDefault();last.focus();}
      if(!event.shiftKey&&document.activeElement===last){event.preventDefault();first.focus();}
    };
    dialog?.addEventListener('keydown',trap);
    return ()=>{clearTimeout(timer);dialog?.removeEventListener('keydown',trap);previous?.focus();};
  },[modal]);
  useEffect(()=>{if(selectedId&&!nodes.some(n=>n.id===selectedId))setSelectedId(null);},[nodes,selectedId]);

  const save = useCallback(()=>{
    const date=new Date().toISOString();
    const nextLogs=[{time:clockTime(),message:'流程配置已保存，新版本已生成',source:'工作空间',level:'success' as const},...logs].slice(0,100);
    onSave(flow.id,{name:flowName,nodes,edges,running,elapsed,logs:nextLogs,dirty:false,savedAt:date,updatedAt:date});
    setSavedAt(date);setUpdatedAt(date);setDirty(false);setLogs(nextLogs);notify('流程已保存，版本记录已更新');
  },[flow.id,nodes,edges,flowName,running,elapsed,logs,onSave,notify]);
  useEffect(()=>{const handler=(event:KeyboardEvent)=>{if((event.metaKey||event.ctrlKey)&&event.key==='s'){event.preventDefault();save();}if(event.key==='Escape'){setModal(null);setMenu(false);setLibraryOpen(false);}};window.addEventListener('keydown',handler);return ()=>window.removeEventListener('keydown',handler);},[save]);
  const undo = ()=>{const snap=past.at(-1);if(!snap)return;setFuture(f=>[...f,{nodes,edges,name:flowName}]);setPast(p=>p.slice(0,-1));setNodes(snap.nodes);setEdges(snap.edges);setFlowName(snap.name);setDirty(true);};
  const redo = ()=>{const snap=future.at(-1);if(!snap)return;setPast(p=>[...p,{nodes,edges,name:flowName}]);setFuture(f=>f.slice(0,-1));setNodes(snap.nodes);setEdges(snap.edges);setFlowName(snap.name);setDirty(true);};
  const handleNodesChange = (changes:NodeChange<FlowNode>[])=>{if(changes.some(c=>c.type==='remove'))remember();if(changes.some(c=>c.type==='position'&&c.dragging))setDirty(true);onNodesChange(changes);};
  const handleEdgesChange = (changes:EdgeChange<FlowEdge>[])=>{if(changes.some(c=>c.type==='remove'))remember();onEdgesChange(changes);};
  const validConnection = (connection:Connection|FlowEdge)=>{
    if(connection.source===connection.target||edges.some(e=>e.source===connection.source&&e.target===connection.target))return false;
    const target=nodes.find(n=>n.id===connection.target);if(!target)return false;
    const visited=new Set<string>();
    const cycle=(node:FlowNode):boolean=>{if(node.id===connection.source)return true;if(visited.has(node.id))return false;visited.add(node.id);return getOutgoers(node,nodes,edges).some(cycle);};
    return !cycle(target);
  };
  const connect = (connection:Connection)=>{remember();setEdges(es=>addEdge({...connection,type:'dataflow',data:{total:0,rate:0,running,label:'数据传输'}},es));log('已创建新的节点连接','编排画布');};
  const addNode = (kind:NodeKind, position?:{x:number;y:number})=>{
    const item=catalog.find(c=>c.kind===kind);
    if(!item)return;
    const box=canvasRef.current?.getBoundingClientRect();
    const center=box?screenToFlowPosition({x:box.x+box.width/2,y:box.y+box.height/2}):{x:210,y:180};
    const location=position || {x:center.x-113,y:center.y-78};
    if(!position){
      for(let i=0;i<20 && nodes.some(n=>Math.abs(n.position.x-location.x)<230 && Math.abs(n.position.y-location.y)<170);i++){
        location.x+=45;location.y+=95;
      }
    }
    const id=createId(kind);
    remember();
    setNodes(ns=>[...ns.map(n=>({...n,selected:false})),{id,type:'processor',selected:true,position:location,data:{kind,label:item.name,subtitle:item.subtitle,category:item.category,table:'',batch:1000,enabled:true}}]);
    setSelectedId(id);setSelectedEdgeId(null);setLibraryOpen(false);setPanMode(false);
    if(!position)setCenter(location.x+113,location.y+78,{zoom:Math.max(.8,getZoom()),duration:300});
    notify(`已添加 ${item.name}，拖动端口可连接节点`);log(`添加节点：${item.name}`,'编排画布');
  };
  const updateNode = (data:Partial<FlowNode['data']>)=>{remember();setNodes(ns=>ns.map(n=>n.id===selectedId?{...n,data:{...n.data,...data}}:n));};
  const deleteSelection = ()=>{remember();if(selectedId){setNodes(ns=>ns.filter(n=>n.id!==selectedId));setEdges(es=>es.filter(e=>e.source!==selectedId&&e.target!==selectedId));log(`已删除节点：${selected?.data.label}`,'编排画布');setSelectedId(null);}else if(selectedEdgeId){setEdges(es=>es.filter(e=>e.id!==selectedEdgeId));setSelectedEdgeId(null);}notify('已删除，可通过撤销恢复');};
  const toggleRun=()=>{if(!running&&(nodes.length===0||edges.length===0)){notify('请先添加节点并连接数据流');return;}setRunning(!running);log(running?'流程已暂停，数据传输已停止':'流程已启动，恢复模拟数据传输','调度服务',running?'warning':'success');notify(running?'流程已暂停':'流程已开始模拟运行');};
  const exportFlow=()=>{const blob=new Blob([JSON.stringify({version:1,name:flowName,nodes,edges},null,2)],{type:'application/json'});const url=URL.createObjectURL(blob);const a=document.createElement('a');a.href=url;a.download=`${flowName}.json`;a.click();URL.revokeObjectURL(url);setMenu(false);notify('流程定义已导出');};


  const shownEdges=edges.map(e=>({...e,data:{...e.data!,running:running&&(e.data?.rate||0)>0&&!!nodes.find(n=>n.id===e.source)?.data.enabled&&!!nodes.find(n=>n.id===e.target)?.data.enabled}}));
  const shownNodes=nodes.map(n=>({...n,data:{...n.data,running,rate:shownEdges.filter(e=>e.source===n.id||e.target===n.id).reduce((max,e)=>Math.max(max,e.data?.running?(e.data?.rate||0):0),0)}}));
  const sourceIds=nodes.filter(n=>n.data.category==='数据源').map(n=>n.id);
  const sinkIds=nodes.filter(n=>n.data.category==='数据目标').map(n=>n.id);
  const inputEdges=shownEdges.filter(e=>sourceIds.includes(e.source));
  const total=inputEdges.reduce((a,e)=>a+(e.data?.total||0),0);
  const output=shownEdges.filter(e=>sinkIds.includes(e.target)).reduce((a,e)=>a+(e.data?.total||0),0);
  const rate=inputEdges.reduce((a,e)=>a+(e.data?.running?e.data.rate:0),0);
  const enabledNodes=nodes.filter(n=>n.data.enabled).length;
  const duration=`${String(Math.floor(elapsed/3600)).padStart(2,'0')}:${String(Math.floor(elapsed/60)%60).padStart(2,'0')}:${String(elapsed%60).padStart(2,'0')}`;
  const filteredCatalog=catalog.filter(c=>(libraryCategory==='全部组件'||c.category===libraryCategory)&&`${c.name}${c.description}`.toLowerCase().includes(librarySearch.toLowerCase()));

  return <div className="flow-detail">
      <div className="detail-backbar"><button onClick={onBack}><ArrowLeft size={14}/>返回数据流列表</button><span>数据流 / {flowName}</span></div>
      <section className="page-heading"><div className="page-title-row"><div className="page-symbol"><Workflow size={24}/></div><div><div className="title-line"><h1>{flowName}</h1><span className={`status-badge ${running?'':'paused'}`}><i/>{running?'运行中':'已暂停'}</span></div><p>连接业务数据，实时清洗转换，持续驱动数据洞察。</p></div></div><div className="page-buttons"><button className="button button-light" onClick={save}><Cloud size={16}/>{dirty?'保存更改':'保存流程'}</button><button className={`button ${running?'button-dark':'button-primary'}`} onClick={toggleRun}>{running?<Pause size={15} fill="currentColor"/>:<Play size={15} fill="currentColor"/>}{running?'暂停运行':'启动流程'}</button><div className="menu-wrap"><button className="button square" title="更多操作" onClick={()=>setMenu(v=>!v)}><Ellipsis size={19}/></button>{menu&&<div className="dropdown"><button onClick={exportFlow}><Download size={15}/>导出流程 JSON</button><button onClick={onVersions}><GitBranch size={15}/>查看版本记录</button><button onClick={()=>{setMenu(false);setModal('settings');}}><Settings2 size={15}/>画布设置</button><button onClick={()=>{setMenu(false);setModal('help');}}><BookOpen size={15}/>操作指南</button></div>}</div></div></section>
      <div className="tabbar"><div className="tabs"><button className="active"><GitBranch size={16}/>流程编排</button><button onClick={onVersions}><Clock3 size={16}/>版本记录</button></div><div className="save-state"><CheckCheck size={14}/>{dirty?'草稿已暂存 · 待保存版本':savedAt?`保存于 ${new Date(savedAt).toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit'})}`:'示例流程已就绪'}<span className="version-tag">实时同步</span></div></div>
      <div className="editor-workspace">
        <div className="canvas" ref={canvasRef}>
          <div className="canvas-top"><div className="canvas-label"><span className="live-indicator"/>LIVE CANVAS<span className="canvas-label-divider"/>{nodes.length} 个节点<span>·</span>{edges.length} 条连接</div><button className="button add-node" onClick={()=>{setLibrarySearch('');setLibraryCategory('全部组件');setLibraryOpen(v=>!v);}}><Plus size={15}/>添加节点</button></div>
          <ReactFlow nodes={shownNodes} edges={shownEdges} onNodesChange={handleNodesChange} onEdgesChange={handleEdgesChange} nodeTypes={nodeTypes} edgeTypes={edgeTypes} onConnect={connect} isValidConnection={validConnection} onNodeClick={(_,node)=>{setSelectedId(node.id);setSelectedEdgeId(null);}} onEdgeClick={(_,edge)=>{setSelectedEdgeId(edge.id);setSelectedId(null);}} onPaneClick={()=>{setSelectedId(null);setSelectedEdgeId(null);setMenu(false);}} onNodeDragStart={remember} fitView fitViewOptions={{padding:canvasPadding,minZoom:.3,maxZoom:1.1}} minZoom={.3} maxZoom={1.6} onMove={(_,viewport)=>setZoom(viewport.zoom)} panOnDrag={panMode?true:[1,2]} selectionOnDrag={!panMode} nodesDraggable={!panMode} deleteKeyCode={modal||libraryOpen?null:['Backspace','Delete']} onDragOver={e=>{e.preventDefault();e.dataTransfer.dropEffect='copy';}} onDrop={e=>{e.preventDefault();const kind=e.dataTransfer.getData('application/tapflow') as NodeKind;if(catalog.some(c=>c.kind===kind))addNode(kind,screenToFlowPosition({x:e.clientX,y:e.clientY}));}}>
            <Background variant={BackgroundVariant.Dots} gap={18} size={1} color="#d4d8de"/>
            {showMinimap&&<MiniMap position="bottom-right" nodeColor={node=>({mysql:'#86acdd',kafka:'#b3a0d2',filter:'#8a9fbe',transform:'#d3b481',postgres:'#89a9d3',warehouse:'#d4bc76'}[node.data.kind as NodeKind])} maskColor="rgba(241,245,249,.72)" nodeStrokeWidth={0} pannable zoomable/>}
          </ReactFlow>
          {nodes.length===0&&<div className="empty-canvas"><span><Workflow size={34}/></span><h2>每一条数据流，从连接开始</h2><p>添加数据源、处理节点和目标，构建你的第一个数据流。</p><button className="button button-primary" onClick={()=>setLibraryOpen(true)}><Plus size={16}/>添加第一个节点</button></div>}
          <div className="canvas-legend"><span><i className="legend-source"/>数据源</span><span><i className="legend-process"/>数据处理</span><span><i className="legend-target"/>数据目标</span><span className="legend-stream"><span>···➜</span>实时数据流</span></div>
          <div className="canvas-tools"><button title="选择模式" className={!panMode?'selected':''} onClick={()=>setPanMode(false)}><MousePointer2 size={17}/></button><button title="拖动画布" className={panMode?'selected':''} onClick={()=>setPanMode(true)}><Hand size={17}/></button><i/><button title="撤销" onClick={undo} disabled={!past.length}><Undo2 size={16}/></button><button title="重做" onClick={redo} disabled={!future.length}><Redo2 size={16}/></button><i/><button title="缩小" onClick={()=>zoomOut()}><ZoomOut size={17}/></button><span className="zoom-value">{Math.round(zoom*100)}%</span><button title="放大" onClick={()=>zoomIn()}><ZoomIn size={17}/></button><i/><button title="适应画布" onClick={()=>fitView({padding:canvasPadding,duration:400})}><Maximize size={16}/></button></div>
          {libraryOpen&&<section className="node-library" aria-label="节点组件库"><div className="node-library-heading"><div><strong>添加节点</strong><span>点击添加，或拖入画布</span></div><button title="关闭组件库" onClick={()=>setLibraryOpen(false)}><X size={16}/></button></div><div className="search-field"><Search size={14}/><input autoFocus aria-label="搜索节点" placeholder="搜索组件…" value={librarySearch} onChange={e=>setLibrarySearch(e.target.value)}/></div><div className="library-tabs">{['全部组件','数据源','数据处理','数据目标'].map(c=><button className={libraryCategory===c?'active':''} onClick={()=>setLibraryCategory(c)} key={c}>{c==='全部组件'?'全部':c}</button>)}</div><div className="node-library-list">{filteredCatalog.map(c=><button key={c.kind} className="library-node" draggable onDragStart={e=>{e.dataTransfer.setData('application/tapflow',c.kind);e.dataTransfer.effectAllowed='copy';}} onClick={()=>addNode(c.kind)}><ConnectorIcon kind={c.kind} size={19}/><span><strong>{c.name}</strong><small>{c.description}</small></span><Plus size={14}/></button>)}</div>{filteredCatalog.length===0&&<p className="empty-search">没有匹配的组件</p>}</section>}
          <div className="canvas-hint">拖动节点编排 · 连接端口建立数据流</div>
        </div>
        <aside className="inspector">
          <div className="inspector-header"><span><SlidersHorizontal size={16}/>{selected?'节点配置':selectedEdge?'连接详情':'流程概览'}</span>{(selected||selectedEdge)?<button title="关闭详情" onClick={()=>{setSelectedId(null);setSelectedEdgeId(null);}}><X size={16}/></button>:<span className="inspector-more"><Ellipsis size={17}/></span>}</div>
          <div className="inspector-scroll">
          {selected?<NodeInspector key={selected.id} node={selected} running={running} onUpdate={updateNode} onDelete={deleteSelection} onDuplicate={()=>{remember();const id=createId('node');setNodes(ns=>[...ns,{...selected,id,position:{x:selected.position.x+40,y:selected.position.y+180},data:{...selected.data,label:`${selected.data.label} 副本`}}]);setSelectedId(id);notify('节点已复制');}}/>:selectedEdge?<><div className="overview-identity"><span className="overview-icon"><ArrowRight size={24}/></span><h3>数据传输连接</h3><p>{nodes.find(n=>n.id===selectedEdge.source)?.data.label}<br/>↓<br/>{nodes.find(n=>n.id===selectedEdge.target)?.data.label}</p></div><div className="inspector-section"><h4>实时传输指标<span>模拟</span></h4><div className="detail-row"><span>累计传输</span><strong>{number(selectedEdge.data?.total||0)} 条</strong></div><div className="detail-row"><span>当前速率</span><strong>{running?number(selectedEdge.data?.rate||0):0} 条/s</strong></div><div className="detail-row"><span>传输状态</span><span className="green-text">{shownEdges.find(e=>e.id===selectedEdgeId)?.data?.running?'传输中':'已暂停'}</span></div></div><div className="inspector-section"><p className="field-hint">连线上的光点表示传输方向，数字展示已累计传输的记录数量。</p><button className="button danger-outline full-width" onClick={deleteSelection}><Trash2 size={14}/>删除连接</button></div></>:<>
            <div className="overview-identity"><span className="overview-icon"><Workflow size={26}/></span><h3>{flowName}</h3><p>将分散的数据，连接成业务价值</p><span className="tag-outline"><Radio size={11}/>实时同步</span></div>
            <div className="inspector-section"><h4>基本信息</h4><div className="detail-row"><span>流程 ID</span><code title={flow.id}>{flow.id.length>21?`${flow.id.slice(0,18)}…`:flow.id}</code></div><div className="detail-row"><span>运行模式</span><strong>流式处理 <Zap size={11}/></strong></div><div className="detail-row"><span>创建者</span><strong><span className="tiny-avatar">L</span>Local workspace</strong></div><div className="detail-row"><span>最近保存</span><strong>{savedAt?new Date(savedAt).toLocaleDateString('zh-CN'):'尚未保存'}</strong></div></div>
            <div className="inspector-section"><h4>节点分布<span>{nodes.length} 个节点</span></h4><div className="distribution-bar">{['数据源','数据处理','数据目标'].map((cat,i)=><span key={cat} className={`segment-${i}`} style={{flex:nodes.filter(n=>n.data.category===cat).length||.001}}/>)}</div>{['数据源','数据处理','数据目标'].map((cat,i)=><div className="detail-row distribution-row" key={cat}><span><i className={`distribution-dot segment-${i}`}/>{cat}</span><strong>{nodes.filter(n=>n.data.category===cat).length}<small>个</small></strong></div>)}</div>
            <div className="inspector-section health-section"><h4>运行健康度<span className="green-text"><ShieldCheck size={12}/>正常</span></h4><div className="health-metric"><strong>{running?enabledNodes:0}<small> / {nodes.length}</small></strong><span>活跃节点</span><Sparkline/></div><div className="health-note"><Check size={13}/>{running?'所有已启用节点正在模拟运行':'流程已暂停，可随时恢复运行'}</div></div>
            <div className="inspector-tip"><MousePointer2 size={17}/><p>点击画布中的节点，<br/>查看配置与运行详情。</p></div>
          </>}
          </div>
          <div className="inspector-footer"><span className="small-green-dot"/>模拟数据环境<span>DEMO</span></div>
        </aside>
      </div>
      <section className={`monitor ${monitorOpen?'':'collapsed'}`}><div className="monitor-header"><div className="monitor-tabs"><button className={monitorTab==='overview'?'active':''} onClick={()=>{setMonitorTab('overview');setMonitorOpen(true);}}><Activity size={15}/>运行概览</button><button className={monitorTab==='logs'?'active':''} onClick={()=>{setMonitorTab('logs');setMonitorOpen(true);}}>运行日志<span>{logs.length}</span></button></div><div className="monitor-actions"><span><i className={running?'small-green-dot':'small-gray-dot'}/>{running?'实时更新':'更新已暂停'}</span><button title={monitorOpen?'收起监控':'展开监控'} onClick={()=>setMonitorOpen(v=>!v)}>{monitorOpen?<PanelBottomClose size={15}/>:<PanelBottomOpen size={15}/>}</button></div></div>{monitorOpen&&(monitorTab==='overview'?<div className="metrics-grid"><Metric icon={<ArrowDownToLine size={15}/>} label="累计读取" value={compact(total)} unit="条" change="源端成功读取" seed={tick*.1}/><Metric icon={<ArrowUpRight size={15}/>} label="累计写入" value={compact(output)} unit="条" change="目标端成功写入" seed={tick*.1+2}/><Metric icon={<Zap size={15}/>} label="当前吞吐量" value={number(rate)} unit="条/s" change={running?'数据正在持续流入':'流程已暂停'} seed={tick*.1+4}/><Metric icon={<Clock3 size={15}/>} label="运行时长" value={duration} unit="" change="本次模拟运行" noChart/></div>:<LogTable logs={logs} compactView/> )}</section>
    {modal&&<div className="modal-backdrop" onMouseDown={e=>{if(e.target===e.currentTarget)setModal(null);}}><section ref={modalRef} role="dialog" aria-modal="true" aria-labelledby="modal-title" className="modal"><div className="modal-heading"><div><span className="eyebrow">TAPFLOW WORKSPACE</span><h2 id="modal-title">{{help:'从连接开始，让数据流动',settings:'画布设置'}[modal]}</h2></div><button className="icon-button" title="关闭弹窗" onClick={()=>setModal(null)}><X size={20}/></button></div>
      {modal==='help'&&<><p className="modal-description">一个可视化的数据工作台，从数据采集到实时分析。</p><div className="guide-steps">{[{title:'添加与连接',text:'点击「添加节点」选择组件。从节点右侧端口拖到下一个节点的左侧端口，建立有向连接。',icon:Plus},{title:'编排与配置',text:'拖动节点调整布局。点击节点可修改名称、数据表和批次大小，也可以启用、禁用或复制节点。',icon:SlidersHorizontal},{title:'观察数据流动',text:'启动流程后，光点沿连线从源流向目标。连线展示累计条数与每秒速率；暂停后计数和动画同时停止。',icon:Activity},{title:'保存你的工作',text:'使用 Ctrl / ⌘ + S 保存到浏览器。更多操作中可以导出 JSON。选中节点或连线，按 Delete 删除。',icon:Cloud}].map((step,i)=><div className="guide-step" key={step.title}><span><step.icon size={20}/></span><div><h3><small>0{i+1}</small>{step.title}</h3><p>{step.text}</p></div></div>)}</div><div className="info-note">当前前端使用模拟指标与示例记录。数据库连接、真实任务调度和采集需接入后端服务。</div><button className="button button-primary full-width" onClick={()=>setModal(null)}>开始编排<ArrowRight size={15}/></button></>}
      {modal==='settings'&&<><p className="modal-description">调整当前工作空间的画布和演示体验。</p><label className="form-label">工作空间名称<input value="默认工作空间" readOnly/></label><label className="form-label">模拟传输速率<select value={simulationSpeed} onChange={e=>setSimulationSpeed(Number(e.target.value))}><option value={.5}>0.5× · 慢速观察</option><option value={1}>1× · 标准速率</option><option value={2}>2× · 高吞吐演示</option></select></label><div className="setting-row"><div><strong>显示画布缩略图</strong><p>快速定位与导航大型数据流</p></div><button role="switch" aria-checked={showMinimap} aria-label="显示画布缩略图" className={`toggle ${showMinimap?'on':''}`} onClick={()=>setShowMinimap(v=>!v)}><span/></button></div><div className="info-note"><strong>本地演示模式</strong><br/>当前不连接真实数据库。节点参数用于配置展示，模拟速率可在上方调整。</div><button className="button button-primary full-width" onClick={()=>{setModal(null);notify('工作空间设置已应用');}}>完成<Check size={15}/></button></>}
    </section></div>}
    {toast&&<div role="status" className="toast"><span><Check size={14}/></span>{toast}<button title="关闭提示" onClick={()=>setToast('')}><X size={14}/></button></div>}
  </div>;
}

function Metric({icon,label,value,unit,change,noChart=false,seed=0}:{icon:React.ReactNode;label:string;value:string;unit:string;change:string;noChart?:boolean;seed?:number}){return <div className="metric"><div className="metric-label">{icon}{label}<span className="metric-dot">···</span></div><div className="metric-value">{value}<small>{unit}</small></div><div className="metric-note"><span className="small-green-dot"/>{change}</div>{!noChart&&<Sparkline fill seed={seed}/>}</div>;}

function NodeInspector({node,running,onUpdate,onDelete,onDuplicate}:{node:FlowNode;running:boolean;onUpdate:(data:Partial<FlowNode['data']>)=>void;onDelete:()=>void;onDuplicate:()=>void}){
  const [name,setName]=useState(node.data.label),[table,setTable]=useState(node.data.table),[batch,setBatch]=useState(String(node.data.batch));
  const [applied,setApplied]=useState(false);
  useEffect(()=>{setName(node.data.label);setTable(node.data.table);setBatch(String(node.data.batch));},[node.data.label,node.data.table,node.data.batch]);
  return <><div className="node-inspector-identity"><ConnectorIcon kind={node.data.kind} size={26}/><h3>{node.data.label}</h3><p>{node.data.subtitle}</p><span className={`status-badge ${running&&node.data.enabled?'':'paused'}`}><i/>{!node.data.enabled?'已禁用':running?'运行中':'已暂停'}</span></div><form className="inspector-section config-form" onSubmit={e=>{e.preventDefault();onUpdate({label:name.trim(),table:table.trim(),batch:Number(batch)});setApplied(true);}}><h4>节点属性<span>CONFIGURATION</span></h4><label className="form-label">节点名称<input required maxLength={30} value={name} onChange={e=>{setName(e.target.value);setApplied(false);}}/></label><label className="form-label">{node.data.category==='数据处理'?'处理表达式':'数据表 / Topic'}<input value={table} placeholder={node.data.category==='数据处理'?'输入字段映射或过滤规则':'schema.table'} onChange={e=>{setTable(e.target.value);setApplied(false);}}/></label><label className="form-label">批次大小<div className="input-unit"><input required type="number" min={1} max={100000} value={batch} onChange={e=>{setBatch(e.target.value);setApplied(false);}}/><span>条 / 批次</span></div></label><div className="setting-row compact-setting"><strong>启用节点</strong><button type="button" role="switch" aria-checked={node.data.enabled} aria-label="启用节点" className={`toggle ${node.data.enabled?'on':''}`} onClick={()=>onUpdate({enabled:!node.data.enabled})}><span/></button></div><button disabled={!name.trim()} className="button button-primary full-width" type="submit">{applied?<Check size={14}/>:<CheckCheck size={14}/>} {applied?'配置已应用':'应用配置'}</button><p className="field-hint">配置仅保存在前端。接入后端后可用于真实任务执行。</p></form><div className="inspector-section node-actions"><button className="button button-light full-width" onClick={onDuplicate}><Copy size={14}/>复制节点</button><button className="button danger-outline full-width" onClick={onDelete}><Trash2 size={14}/>删除节点</button></div></>;
}
function LogTable({logs,compactView=false}:{logs:Log[];compactView?:boolean}){return <div className={`log-table-wrap ${compactView?'compact-log':''}`}><table className="log-table"><thead><tr><th>时间</th><th>级别</th><th>节点 / 服务</th><th>事件详情</th></tr></thead><tbody>{logs.map((l,i)=><tr key={`${l.time}-${i}`}><td className="mono">{l.time}</td><td><span className={`log-level ${l.level}`}>{l.level.toUpperCase()}</span></td><td>{l.source}</td><td>{l.message}</td></tr>)}</tbody></table></div>;}
