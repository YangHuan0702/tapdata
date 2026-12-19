import { memo } from 'react';
import { BaseEdge, EdgeLabelRenderer, getBezierPath, Handle, Position } from '@xyflow/react';
import type { EdgeProps, NodeProps } from '@xyflow/react';
import { ArrowDownToLine, Braces, Database, Filter, MoreHorizontal, Radio, Zap } from 'lucide-react';
import type { FlowEdge, FlowNode, NodeKind } from '../model';
import { compact, number } from '../model';

export function ConnectorIcon({kind, size=22}: {kind: NodeKind; size?: number}) {
  const Icon = {mysql:Database,kafka:Radio,filter:Filter,transform:Braces,postgres:Database,warehouse:ArrowDownToLine}[kind];
  return <span className={`connector-icon ${kind}`}><Icon size={size} strokeWidth={1.8}/></span>;
}

export const ProcessorNode = memo(function ProcessorNode({data, selected}: NodeProps<FlowNode>) {
  const active = data.running && data.enabled;
  return <div className={`processor-node ${selected?'is-selected':''} ${!data.enabled?'is-disabled':''}`}>
    {data.category !== '数据源' && <Handle type="target" position={Position.Left} />}
    <div className="node-heading"><ConnectorIcon kind={data.kind}/><span className="node-kind">{data.category}</span><MoreHorizontal size={18} className="node-more" /></div>
    <div className="node-title">{data.label}</div><div className="node-subtitle">{data.subtitle}</div>
    <div className="node-divider" />
    <div className="node-bottom"><span className={`node-status ${active?'active':''}`}><i/>{!data.enabled?'已禁用':active?'运行中':'已暂停'}</span><span className="node-rate">{active?number(data.rate || 0):'0'} <small>条/s</small></span></div>
    {data.category !== '数据目标' && <Handle type="source" position={Position.Right} />}
  </div>;
});

export const DataFlowEdge = memo(function DataFlowEdge({id,sourceX,sourceY,targetX,targetY,sourcePosition,targetPosition,data,selected}: EdgeProps<FlowEdge>) {
  const [path,x,y] = getBezierPath({sourceX,sourceY,targetX,targetY,sourcePosition,targetPosition});
  const active = data?.running;
  return <>
    <BaseEdge id={id} path={path} style={{stroke:selected?'#12815f':active?'#91bba9':'#bcc8c2',strokeWidth:selected?2.5:1.7}} interactionWidth={22}/>
    <path d={path} fill="none" stroke={active?'#259471':'#bcc8c2'} strokeWidth="1.7" strokeDasharray="4 7" className={active?'flow-dashes':''} />
    {active && [0,1,2].map(i=><circle key={i} r="3" fill="#168560" className="flow-particle"><animateMotion dur="2.8s" begin={`${-i*0.93}s`} repeatCount="indefinite" path={path}/></circle>)}
    <path d={`M ${targetX-7} ${targetY-4} L ${targetX-2} ${targetY} L ${targetX-7} ${targetY+4}`} fill="none" stroke={active?'#259471':'#bcc8c2'} strokeWidth="1.5" />
    <EdgeLabelRenderer><div className={`edge-label ${selected?'selected':''}`} style={{transform:`translate(-50%, -50%) translate(${x}px,${y}px)`}}><div><span className={`edge-dot ${active?'active':''}`}/><strong>{compact(data?.total || 0)}</strong><span>条</span></div><small><Zap size={10}/>{active?number(data?.rate || 0):'0'} 条/s</small></div></EdgeLabelRenderer>
  </>;
});

export function Sparkline({color='#2b9375', fill=false, seed=0}: {color?:string;fill?:boolean;seed?:number}) {
  const points = Array.from({length:36},(_,i)=>`${i*4},${28-(Math.sin(i*1.2+seed)*5+Math.sin(i*.47+seed)*6+i*.25)}`).join(' ');
  return <svg className="sparkline" viewBox="0 0 140 40" preserveAspectRatio="none" aria-hidden="true">{fill&&<polygon points={`0,40 ${points} 140,40`} fill={color} opacity=".09"/>}<polyline points={points} fill="none" stroke={color} strokeWidth="1.6" vectorEffect="non-scaling-stroke"/></svg>;
}
