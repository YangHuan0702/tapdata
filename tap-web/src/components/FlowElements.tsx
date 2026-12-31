import { checkNode } from '../graph';
import { memo, createContext, useContext } from 'react';
import { BaseEdge, EdgeLabelRenderer, getBezierPath, Handle, Position } from '@xyflow/react';
import type { EdgeProps, NodeProps } from '@xyflow/react';
import {
  ArrowDownToLine,
  Braces,
  Cloud,
  Folder,
  Database,
  Filter,
  MoreHorizontal,
  Radio,
} from 'lucide-react';
import type { FlowEdge, FlowNode, NodeKind } from '../model';

export function ConnectorIcon({ kind, size = 22 }: { kind: NodeKind; size?: number }) {
  const icons: Record<string, typeof Database> = {
    s3: Cloud,
    local: Folder,
    mysql: Database,
    mariadb: Database,
    kafka: Radio,
    filter: Filter,
    transform: Braces,
    postgres: Database,
    warehouse: ArrowDownToLine,
  };
  const Icon = icons[kind] || Database;
  return (
    <span className={`connector-icon ${kind}`}>
      <Icon size={size} strokeWidth={1.8} />
    </span>
  );
}

export const CanvasActions = createContext<{
  menu: (id: string, x: number, y: number) => void;
  insert: (id: string) => void;
}>({ menu: () => {}, insert: () => {} });
export const ProcessorNode = memo(function ProcessorNode({ id, data, selected }: NodeProps<FlowNode>) {
  const actions = useContext(CanvasActions);
  const error = checkNode(data);
  const summary =
    data.category === '数据处理'
      ? (data.rules?.length || 0) + ' 条规则'
      : data.query || data.filePath || data.table || data.subtitle;
  return (
    <div
      title={data.comment}
      data-role={data.category}
      className={`processor-node ${error ? 'incomplete' : ''} ${selected ? 'is-selected' : ''} ${!data.enabled ? 'is-disabled' : ''}`}
    >
      {data.category !== '数据源' && <Handle type="target" position={Position.Left} />}
      <div className="node-heading">
        <ConnectorIcon kind={data.kind} />
        <span className="node-kind">{data.category}</span>
        <button
          className="nodrag"
          title="节点操作"
          onClick={(e) => {
            e.stopPropagation();
            actions.menu(id, e.clientX, e.clientY);
          }}
        >
          <MoreHorizontal size={18} />
        </button>
      </div>
      <div className="node-title">{data.label}</div>
      <div className="node-subtitle">{summary}</div>
      <div className="node-divider" />
      <div className="node-bottom">
        <span className="node-status">
          <i />
          {data.enabled ? error || '配置完整' : '已禁用'}
        </span>
        <small>{data.group || data.comment}</small>
      </div>
      {data.category !== '数据目标' && <Handle type="source" position={Position.Right} />}
    </div>
  );
});

export const DataFlowEdge = memo(function DataFlowEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  selected,
}: EdgeProps<FlowEdge>) {
  const actions = useContext(CanvasActions);
  const [path, x, y] = getBezierPath({
    sourceX,
    sourceY,
    targetX,
    targetY,
    sourcePosition,
    targetPosition,
  });
  return (
    <>
      <BaseEdge
        id={id}
        path={path}
        style={{ stroke: selected ? '#123e81' : '#9aa9bc', strokeWidth: selected ? 2.5 : 1.7 }}
        interactionWidth={22}
      />
      <path
        d={`M ${targetX - 7} ${targetY - 4} L ${targetX - 2} ${targetY} L ${targetX - 7} ${targetY + 4}`}
        fill="none"
        stroke="#9aa9bc"
        strokeWidth="1.5"
      />
      {
        <EdgeLabelRenderer>
          <div
            className="edge-label"
            style={{ transform: `translate(-50%, -50%) translate(${x}px,${y}px)` }}
          >
            <button className="nodrag nopan" title="插入处理节点" onClick={() => actions.insert(id)}>
              +
            </button>
          </div>
        </EdgeLabelRenderer>
      }
    </>
  );
});
