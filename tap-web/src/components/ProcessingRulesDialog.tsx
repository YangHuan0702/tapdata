import { useState } from 'react';
import { send, message, metadata, type Report, type Field } from '../api';
import Dialog from './Dialog';
import { createId, type FlowNode, type FlowNodeData, type ProcessingRule } from '../model';

export default function ProcessingRulesDialog({
  data,
  inputs,
  targets,
  graph,
  onClose,
  onApply,
}: {
  graph: unknown;
  targets: FlowNode[];
  data: FlowNodeData;
  inputs: FlowNode[];
  onClose: () => void;
  onApply: (rules: ProcessingRule[], legacy: string) => void;
}) {
  const mapping = data.kind === 'transform';
  const [error, setError] = useState('');
  const [target, setTarget] = useState<Field[]>([]);
  const [sample, setSample] = useState<Record<string, unknown>>({});
  const [search, setSearch] = useState('');
  const [join, setJoin] = useState('AND');
  const [field, setField] = useState('');
  const [operator, setOperator] = useState('=');
  const [literal, setLiteral] = useState('');
  const availableFields = [
    ...new Set([
      ...Object.keys(sample),
      ...inputs.flatMap((node) =>
        node.data.kind === 'transform'
          ? (node.data.rules || []).map((rule) => rule.field).filter(Boolean)
          : [],
      ),
    ]),
  ];
  async function load() {
    setError('');
    try {
      const records: Record<string, unknown> = {};
      for (const input of inputs) {
        const report = await send<Report>(
          '/inspect/preview?focus=' + encodeURIComponent(input.id),
          graph,
        );
        if (report.error) throw Error(report.error);
        Object.assign(records, report.after?.[0]);
        if (!report.after?.length && input.data.connectionId) {
          const tables = await metadata(input.data.connectionId);
          for (const f of tables[input.data.table] || []) records[f.field] = null;
        }
      }
      setSample(records);
      const sink = targets.find((t) => t.data.category === '数据目标')?.data;
      if (sink?.connectionId && sink.table) {
        const tables = await metadata(sink.connectionId);
        setTarget(
          tables[sink.table] ||
            Object.entries(tables).find(([k]) => k.endsWith('.' + sink.table))?.[1] ||
            [],
        );
      }
    } catch (e) {
      setError(message(e));
    }
  }
  const quote = (value: string) => '"' + value.replaceAll('"', '""') + '"';
  function auto(order: boolean) {
    const outputs = target.length ? target.map((t) => t.field) : availableFields;
    setRules(
      outputs.map((field, i) => {
        const source = order ? availableFields[i] : availableFields.find((v) => v === field);
        return { ...newRule(), field, expression: source ? quote(source) : '' };
      }),
    );
  }
  function condition() {
    const raw = literal.trim();
    const value = /^-?\d+(\.\d+)?$/.test(raw) ? raw : "'" + literal.replaceAll("'", "''") + "'";
    const column =
      typeof sample[field] === 'string' && /^-?\d+(\.\d+)?$/.test(raw)
        ? 'CAST(' + quote(field) + ' AS REAL)'
        : quote(field);
    return column + ' ' + operator + (operator.startsWith('IS ') ? '' : ' ' + value);
  }
  const newRule = () => ({
    id: createId('rule'),
    operation: mapping ? ('map' as const) : ('keep' as const),
    field: '',
    expression: '',
  });
  const [rules, setRules] = useState(
    () =>
      data.rules?.map((rule) => ({ ...rule, id: createId('rule') })) ?? (data.table ? [] : [newRule()]),
  );
  const [legacy, setLegacy] = useState(data.table || '');
  const patch = (id: string, changes: Partial<ProcessingRule>) =>
    setRules((current) => current.map((r) => (r.id === id ? { ...r, ...changes } : r)));
  const normalized = rules.map(({ operation, field, expression }) => ({
    operation,
    field: field.trim(),
    expression: expression.trim(),
  }));
  const fields = normalized.map((r) => r.field);
  const duplicate = mapping && fields.some((field, i) => field && fields.indexOf(field) !== i);
  const incomplete = normalized.some(
    (r) => !r.expression || ((mapping || r.operation === 'assign') && !r.field),
  );
  return (
    <Dialog title={mapping ? '编辑字段映射' : '编辑清洗规则'} onClose={onClose}>
      <form
        className={mapping ? 'processing-rules mapping' : 'processing-rules'}
        onSubmit={(event) => {
          event.preventDefault();
          if (!duplicate && !incomplete) onApply(normalized, legacy.trim());
        }}
      >
        <p className="modal-description">
          {mapping
            ? '每项映射定义一个输出字段，可引用输入字段或填写计算表达式。'
            : '按列表顺序配置过滤、字段转换或去重规则。'}
        </p>
        <div className="rule-inputs">
          <strong>上游输入</strong>
          {inputs.length ? (
            inputs.map((node) => (
              <div key={node.id}>
                {node.data.label}
                <small>
                  {node.data.filePath || node.data.query || node.data.table || node.data.subtitle}
                </small>
              </div>
            ))
          ) : (
            <p>连接上游节点后，这里会显示输入来源。</p>
          )}
        </div>
        <button type="button" className="button button-light" onClick={load}>
          读取上游字段与样本
        </button>
        {error && <p role="alert">{error}</p>}
        <div className="resources">
          {availableFields
            .filter((f) => f.includes(search))
            .map((f) => (
              <button
                key={f}
                type="button"
                draggable
                onDragStart={(e) => e.dataTransfer.setData('text/plain', quote(f))}
                onClick={() => setField(f)}
              >
                {f} · {String(sample[f] ?? '')}
              </button>
            ))}
        </div>
        {mapping ? (
          <>
            <div className="actions">
              <input placeholder="搜索字段" value={search} onChange={(e) => setSearch(e.target.value)} />
              <button type="button" disabled={!availableFields.length} onClick={() => auto(false)}>
                同名映射
              </button>
              <button type="button" disabled={!availableFields.length} onClick={() => auto(true)}>
                顺序映射
              </button>
              <button type="button" onClick={() => setRules([])}>
                清空映射
              </button>
            </div>
            <datalist id="targetFields">
              {target.map((f) => (
                <option key={f.field} value={f.field}>
                  {f.dtype}
                </option>
              ))}
            </datalist>
            {target
              .filter((f) => !fields.includes(f.field))
              .map((f) => (
                <small key={f.field}>
                  未映射 {f.field} · {f.dtype}{' '}
                </small>
              ))}
          </>
        ) : (
          <div className="conditions">
            <input placeholder="字段名" value={field} onChange={(e) => setField(e.target.value)} />
            <select value={operator} onChange={(e) => setOperator(e.target.value)}>
              {['=', '<>', '>', '>=', '<', '<=', 'LIKE', 'IS NULL', 'IS NOT NULL'].map((op) => (
                <option key={op}>{op}</option>
              ))}
            </select>
            {!operator.startsWith('IS ') && (
              <input placeholder="条件值" value={literal} onChange={(e) => setLiteral(e.target.value)} />
            )}
            <select value={join} onChange={(e) => setJoin(e.target.value)}>
              <option value="AND">全部满足</option>
              <option value="OR">任意满足</option>
            </select>
          </div>
        )}
        {data.table && (
          <label className="form-label">
            原有表达式
            <textarea
              className="rule-expression"
              rows={5}
              value={legacy}
              onChange={(e) => setLegacy(e.target.value)}
            />
          </label>
        )}
        {rules.map((rule, i) => (
          <fieldset key={rule.id}>
            <legend>
              {mapping ? '映射' : '规则'} {i + 1}
            </legend>
            {!mapping && (
              <label className="form-label">
                操作
                <select
                  value={rule.operation}
                  onChange={(e) =>
                    patch(rule.id, {
                      operation: e.target.value as ProcessingRule['operation'],
                      field: '',
                    })
                  }
                >
                  <option value="keep">保留符合条件的行</option>
                  <option value="assign">设置字段值</option>
                  <option value="deduplicate">按键去重</option>
                </select>
              </label>
            )}
            {(mapping || rule.operation === 'assign') && (
              <label className="form-label output">
                输出字段
                <input
                  list="targetFields"
                  required
                  value={rule.field}
                  placeholder="customer_name"
                  onChange={(e) => patch(rule.id, { field: e.target.value })}
                />
              </label>
            )}
            {!mapping && availableFields.length > 0 && (
              <label className="form-label">
                插入上游映射字段
                <select
                  value=""
                  onChange={(e) => {
                    if (e.target.value)
                      patch(rule.id, { expression: rule.expression + quote(e.target.value) });
                  }}
                >
                  <option value="">选择字段并追加到表达式</option>
                  {availableFields.map((field) => (
                    <option key={field}>{field}</option>
                  ))}
                </select>
              </label>
            )}
            <label className="form-label expression">
              {rule.operation === 'keep'
                ? '保留条件'
                : rule.operation === 'deduplicate'
                  ? '去重键表达式'
                  : '字段表达式'}
              <textarea
                onDragOver={(e) => e.preventDefault()}
                onDrop={(e) => {
                  e.preventDefault();
                  patch(rule.id, { expression: e.dataTransfer.getData('text/plain') });
                }}
                required
                className="rule-expression"
                rows={2}
                value={rule.expression}
                onChange={(e) => patch(rule.id, { expression: e.target.value })}
                placeholder={
                  rule.operation === 'keep'
                    ? 'amount > 0 AND customer_id IS NOT NULL'
                    : rule.operation === 'deduplicate'
                      ? 'order_id'
                      : 'TRIM(customer_name)'
                }
              />
            </label>
            {rule.operation === 'keep' && (
              <button
                type="button"
                className="button button-light"
                disabled={!field}
                onClick={() =>
                  patch(rule.id, {
                    expression: rule.expression
                      ? '(' + rule.expression + ') ' + join + ' (' + condition() + ')'
                      : condition(),
                  })
                }
              >
                追加条件组
              </button>
            )}
            {mapping &&
              /^"[^"]+"$/.test(rule.expression) &&
              availableFields.length > 0 &&
              !availableFields.includes(rule.expression.slice(1, -1)) && (
                <p role="alert">上游字段已失效</p>
              )}
            {mapping && !rule.expression && <p role="alert">拖入上游字段或填写表达式</p>}
            {mapping && (
              <select
                aria-label="类型转换"
                value=""
                onChange={(e) =>
                  patch(rule.id, {
                    expression: 'CAST(' + rule.expression + ' AS ' + e.target.value + ')',
                  })
                }
              >
                <option value="" disabled>
                  类型转换
                </option>
                <option>INTEGER</option>
                <option>TEXT</option>
                <option>REAL</option>
              </select>
            )}
            {!mapping && i > 0 && (
              <button
                className="button button-light"
                type="button"
                onClick={() => {
                  const next = [...rules];
                  [next[i - 1], next[i]] = [next[i], next[i - 1]];
                  setRules(next);
                }}
              >
                上移
              </button>
            )}
            <button
              className="button button-light"
              type="button"
              onClick={() => setRules((current) => current.filter((r) => r.id !== rule.id))}
            >
              删除此项
            </button>
          </fieldset>
        ))}
        {duplicate && <p role="alert">每个输出字段只能映射一次。</p>}
        <div className="modal-actions">
          <button
            className="button button-light"
            type="button"
            onClick={() => setRules((current) => [...current, newRule()])}
          >
            {mapping ? '添加映射' : '添加规则'}
          </button>
          <button className="button button-primary" disabled={duplicate || incomplete}>
            应用到节点
          </button>
        </div>
      </form>
    </Dialog>
  );
}
