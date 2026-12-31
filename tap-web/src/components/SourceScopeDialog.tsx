import { plugins } from '../model';
import { useState } from 'react';
import { Results } from './Operations';
import { send, type Report, metadata, message, type Tables } from '../api';
import Dialog from './Dialog';
import { fileFormats, isFileKind, type FileFormat, type FlowNodeData } from '../model';

export type SourceScope = Pick<FlowNodeData, 'table' | 'query' | 'filePath' | 'fileFormat'>;
type Props = {
  data: Pick<FlowNodeData, 'kind' | 'label' | 'connectionId'> & Partial<SourceScope>;
  onClose: () => void;
  onApply: (scope: SourceScope) => void;
};

export default function SourceScopeDialog({ data, onClose, onApply }: Props) {
  const [mode, setMode] = useState(data.query ? 'sql' : 'table');
  const [table, setTable] = useState(data.table || '');
  const [sql, setSql] = useState(data.query || '');
  const [path, setPath] = useState(data.filePath || '');
  const [format, setFormat] = useState<FileFormat>(data.fileFormat || 'CSV');
  const [tables, setTables] = useState<Tables>({});
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);
  async function load() {
    setLoading(true);
    try {
      setTables(await metadata(data.connectionId!));
      setError('');
    } catch (e) {
      setError(message(e));
    } finally {
      setLoading(false);
    }
  }
  const [sample, setSample] = useState<Report>();
  async function formatSql() {
    try {
      const r = await send<{ error?: string; sql: string }>('/inspect/format', {
        query: sql,
        kind: data.kind,
      });
      if (r.error) throw Error(r.error);
      setSql(r.sql);
      setError('');
    } catch (e) {
      setError(message(e));
    }
  }
  async function preview() {
    try {
      setLoading(true);
      setSample(
        await send<Report>('/inspect/preview?focus=source', {
          nodes: [
            {
              id: 'source',
              data: { ...data, category: '数据源', enabled: true, query: sql, table: '' },
            },
          ],
          edges: [],
        }),
      );
    } catch (e) {
      setError(message(e));
    } finally {
      setLoading(false);
    }
  }
  const file = isFileKind(data.kind);
  const database = !file && plugins[data.kind]?.location !== 'TOPIC';
  const useSql = database && mode === 'sql';
  const value = (file ? path : useSql ? sql : table).trim();
  return (
    <Dialog title="指定读取范围" onClose={onClose}>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          if (value)
            onApply({
              table: !file && !useSql ? value : '',
              query: useSql ? value : undefined,
              filePath: file ? value : undefined,
              fileFormat: file ? format : undefined,
            });
        }}
      >
        <p className="modal-description">数据源 · {data.label}</p>
        {database && (
          <label className="form-label">
            读取方式
            <select value={mode} onChange={(e) => setMode(e.target.value)}>
              <option value="table">按表读取</option>
              <option value="sql">自定义 SQL</option>
            </select>
          </label>
        )}
        {!useSql && (
          <>
            <button
              type="button"
              className="button button-light"
              disabled={loading || !data.connectionId}
              onClick={load}
            >
              {loading ? '加载中…' : '浏览可用对象'}
            </button>
            {error && <p role="alert">{error}</p>}
            <datalist id="resources">
              {Object.keys(tables).map((key) => (
                <option key={key}>{key}</option>
              ))}
            </datalist>
            <div className="resources">
              {Object.keys(tables)
                .filter((k) => k.toLowerCase().includes(value.toLowerCase()))
                .map((k) => (
                  <button type="button" key={k} onClick={() => (file ? setPath(k) : setTable(k))}>
                    {k}
                  </button>
                ))}
            </div>
            {tables[table]?.map((f) => (
              <p key={f.field}>
                {f.field} · {f.dtype} {f.pk ? '主键' : ''}
              </p>
            ))}
          </>
        )}
        {file ? (
          <>
            <label className="form-label">
              {plugins[data.kind]?.location === 'BUCKET' ? '对象键' : '相对连接根目录的文件路径'}
              <input
                list="resources"
                autoFocus
                required
                value={path}
                pattern={
                  plugins[data.kind]?.location === 'LOCAL' ? String.raw`(?!/)(?!.*(?:^|/)\.\.(?:/|$))[^\\]+` : undefined
                }
                placeholder="orders/daily.csv"
                onChange={(e) => setPath(e.target.value)}
              />
            {plugins[data.kind]?.location === 'LOCAL' && (
              <small>此处只填写根目录下的文件路径，不需要重复输入连接中配置的根目录。</small>
            )}
            </label>
            <label className="form-label">
              文件格式
              <select value={format} onChange={(e) => setFormat(e.target.value as FileFormat)}>
                {fileFormats.map((f) => (
                  <option key={f}>{f}</option>
                ))}
              </select>
            </label>
          </>
        ) : useSql ? (
          <label className="form-label">
            读取 SQL
            <textarea
              className="rule-expression"
              autoFocus
              required
              rows={8}
              value={sql}
              placeholder="SELECT order_id, amount FROM sales.orders"
              onChange={(e) => setSql(e.target.value)}
            />
            <button type="button" className="button button-light" onClick={formatSql}>
              格式化
            </button>
            <button
              type="button"
              className="button button-light"
              disabled={loading || !sql.trim()}
              onClick={preview}
            >
              预览 SQL
            </button>
            <pre>
              {sql
                .split(/(\b(?:SELECT|FROM|WHERE|AND|OR|LIMIT|AS|JOIN|ON)\b)/gi)
                .map((v, i) => (i % 2 ? <strong key={i}>{v}</strong> : v))}
            </pre>
          </label>
        ) : (
          <label className="form-label">
            {database ? '数据表' : 'Topic'}
            <input
              list="resources"
              autoFocus
              required
              value={table}
              placeholder={database ? 'sales.orders' : 'orders'}
              onChange={(e) => setTable(e.target.value)}
            />
          </label>
        )}
        {useSql && error && <p role="alert">{error}</p>}
        {useSql && sample && <Results report={sample} />}
        <div className="modal-actions">
          <button className="button button-light" type="button" onClick={onClose}>
            取消
          </button>
          <button className="button button-primary" disabled={!value}>
            确认读取范围
          </button>
        </div>
      </form>
    </Dialog>
  );
}
