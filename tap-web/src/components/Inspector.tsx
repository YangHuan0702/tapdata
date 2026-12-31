import { plugins } from '../model';
import { useState } from 'react';
import { fileFormats, isFileKind, type FlowNodeData, type FileFormat } from '../model';
import { metadata, message, type DataConnection, type Tables } from '../api';
import { checkNode } from '../graph';

export default function Inspector({
  data: d,
  connections,
  locked,
  update,
  scope,
  rules,
  remove,
  duplicate,
  preview,
}: {
  data: FlowNodeData;
  connections: DataConnection[];
  locked: boolean;
  update: (v: Partial<FlowNodeData>) => void;
  scope: () => void;
  rules: () => void;
  remove: () => void;
  duplicate: () => void;
  preview: () => void;
}) {
  const file = isFileKind(d.kind);
  const selectedConnection = connections.find((c) => c.id === d.connectionId);
  const localTargetPath =
    plugins[d.kind]?.location === 'LOCAL' && selectedConnection?.rootDirectory && d.filePath
      ? `${selectedConnection.rootDirectory.replace(/\/+$/, '')}/${d.filePath.replace(/^\/+/, '')}`
      : '';
  const [tables, setTables] = useState<Tables>({});
  const [error, setError] = useState('');
  async function load() {
    try {
      setTables(await metadata(d.connectionId!));
      setError('');
    } catch (e) {
      setError(message(e));
    }
  }
  return (
    <div className="inspector-section config-form">
      <label className="form-label">
        节点名称
        <input value={d.label} maxLength={120} onChange={(e) => update({ label: e.target.value })} />
      </label>
      {d.category !== '数据处理' ? (
        <>
          <label className="form-label">
            数据连接
            <select
              value={d.connectionId || ''}
              onChange={(e) => {
                update({ connectionId: e.target.value });
                setTables({});
              }}
            >
              <option value="" disabled>
                选择连接
              </option>
              {connections
                .filter((c) => c.kind === d.kind)
                .map((c) => (
                  <option key={c.id} value={c.id}>
                    {c.name}
                  </option>
                ))}
            </select>
          </label>
          <label className="form-label">
            节点角色
            <select
              disabled={locked}
              title={locked ? '移除连线后可更改角色' : ''}
              value={d.category}
              onChange={(e) =>
                update({ category: e.target.value, query: undefined, increment: undefined })
              }
            >
              <option>数据源</option>
              <option>数据目标</option>
            </select>
          </label>
          {d.category === '数据源' ? (
            <div className="node-scope">
              <h4>读取范围</h4>
              <pre>{d.query || d.filePath || d.table || '尚未指定'}</pre>
              <button className="button button-light" onClick={scope}>
                配置读取范围
              </button>
              {plugins[d.kind]?.incremental && (
                <>
                  <label className="form-label">
                    同步方式
                    <select
                      value={d.increment !== undefined ? 'increment' : 'full'}
                      onChange={(e) => update({ increment: e.target.value === 'full' ? undefined : '' })}
                    >
                      <option value="full">全量</option>
                      <option value="increment">增量</option>
                    </select>
                  </label>
                  {d.increment !== undefined && (
                    <label className="form-label">
                      唯一递增整数字段
                      <input
                        value={d.increment}
                        placeholder="例如 id"
                        onChange={(e) => update({ increment: e.target.value })}
                      />
                      <small>每次最多读取一个批次，发布新版本后重新起算。</small>
                    </label>
                  )}
                </>
              )}
            </div>
          ) : (
            <>
              <label className="form-label">
                {plugins[d.kind]?.location === 'LOCAL'
                  ? '目标文件路径（相对连接根目录）'
                  : file
                    ? '目标路径'
                    : plugins[d.kind]?.location === 'TOPIC'
                      ? 'Topic'
                      : '目标表'}
                <input
                  list="objects"
                  placeholder={plugins[d.kind]?.location === 'LOCAL' ? 'orders/output.csv' : undefined}
                  value={(file ? d.filePath : d.table) || ''}
                  onChange={(e) =>
                    update(file ? { filePath: e.target.value } : { table: e.target.value })
                  }
                />
                {plugins[d.kind]?.location === 'LOCAL' && (
                  <small>
                    {localTargetPath
                      ? `最终写入位置：${localTargetPath}`
                      : `文件路径会拼接到连接根目录 ${selectedConnection?.rootDirectory || ''}`}
                  </small>
                )}
              </label>
              <datalist id="objects">
                {Object.keys(tables).map((key) => (
                  <option key={key}>{key}</option>
                ))}
              </datalist>
              <button className="button button-light" onClick={load}>
                读取目标元数据
              </button>
              {error && <p role="alert">{error}</p>}
              {tables[d.table]?.map((f) => (
                <p key={f.field}>
                  {f.field} · {f.dtype} {f.pk ? '主键' : ''}
                </p>
              ))}
              {file && (
                <label className="form-label">
                  文件格式
                  <select
                    value={d.fileFormat || 'CSV'}
                    onChange={(e) => update({ fileFormat: e.target.value as FileFormat })}
                  >
                    {fileFormats.map((f) => (
                      <option key={f}>{f}</option>
                    ))}
                  </select>
                </label>
              )}
            </>
          )}
          {file && d.fileFormat === 'CSV' && (
            <details>
              <summary>CSV 配置</summary>
              <label className="form-label">
                分隔符
                <select
                  value={d.delimiter || ','}
                  onChange={(e) => update({ delimiter: e.target.value })}
                >
                  {[',', ';', '|', '\t'].map((v) => (
                    <option key={v} value={v}>
                      {v === '\t' ? '制表符' : v}
                    </option>
                  ))}
                </select>
              </label>
              <label className="form-label">
                编码
                <select
                  value={d.encoding || 'utf-8'}
                  onChange={(e) => update({ encoding: e.target.value })}
                >
                  <option>utf-8</option>
                  <option>gb18030</option>
                  <option>utf-8-sig</option>
                </select>
              </label>
              <label>
                <input
                  type="checkbox"
                  checked={d.header !== false}
                  onChange={(e) => update({ header: e.target.checked })}
                />{' '}
                包含表头
              </label>
            </details>
          )}
        </>
      ) : (
        <button className="button button-light" onClick={rules}>
          编辑{d.kind === 'filter' ? '清洗规则' : '字段映射'} · {d.rules?.length || 0}
        </button>
      )}
      <details>
        <summary>高级设置</summary>
        <label className="form-label">
          批次大小
          <input
            type="number"
            min={1}
            max={100000}
            value={d.batch || ''}
            onChange={(e) => update({ batch: Number(e.target.value) })}
          />
        </label>
        {d.category === '数据处理' && (
          <label className="form-label">
            并发数
            <select
              value={d.concurrency || 1}
              onChange={(e) => update({ concurrency: Number(e.target.value) })}
            >
              {[1, 2, 3, 4].map((v) => (
                <option key={v}>{v}</option>
              ))}
            </select>
          </label>
        )}
        {!file && d.category !== '数据处理' && plugins[d.kind]?.location !== 'TOPIC' && (
          <label className="form-label">
            数据库超时（秒）
            <input
              type="number"
              min={1}
              max={300}
              value={d.timeout ?? 30}
              onChange={(e) => update({ timeout: Number(e.target.value) })}
            />
          </label>
        )}
        {d.category === '数据源' && (
          <label className="form-label">
            读取失败重试次数
            <select value={d.retries || 0} onChange={(e) => update({ retries: Number(e.target.value) })}>
              {[0, 1, 2, 3].map((v) => (
                <option key={v}>{v}</option>
              ))}
            </select>
          </label>
        )}
        <label className="form-label">
          分组
          <input value={d.group || ''} onChange={(e) => update({ group: e.target.value })} />
        </label>
        <label className="form-label">
          注释
          <textarea
            className="rule-expression"
            value={d.comment || ''}
            onChange={(e) => update({ comment: e.target.value })}
          />
        </label>
      </details>
      <div className="setting-row">
        <strong>启用节点</strong>
        <button
          role="switch"
          aria-checked={d.enabled}
          aria-label="启用节点"
          className={'toggle ' + (d.enabled ? 'on' : '')}
          onClick={() => update({ enabled: !d.enabled })}
        >
          <span />
        </button>
      </div>
      {checkNode(d) && <p role="alert">{checkNode(d)}</p>}
      <button className="button button-primary full-width" disabled={!d.enabled} onClick={preview}>
        预览数据
      </button>
      <div className="actions">
        <button className="button button-light" onClick={duplicate}>
          复制节点
        </button>
        <button className="button danger-outline" onClick={remove}>
          删除节点
        </button>
      </div>
    </div>
  );
}
