import { useState } from 'react';
import { isFileKind } from '../model';
import Dialog from './Dialog';
import { createConnection, send, message } from '../api';
import type { ConnectionKind, DataConnection } from '../api';

import { ports, connectionNames, plugins } from '../plugins';
export { connectionNames } from '../plugins';

export default function ConnectionDialog({
  onClose,
  onCreated,
  initial,
}: {
  initial?: DataConnection;
  onClose: () => void;
  onCreated: (value: DataConnection) => void;
}) {
  const [kind, setKind] = useState<ConnectionKind>(initial?.kind || 'mysql');
  const [port, setPort] = useState(String(initial?.port || 3306));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const [trace, setTrace] = useState('');
  const [step, setStep] = useState(initial ? 2 : 1);
  const [tested, setTested] = useState(false);
  return (
    <Dialog
      title={initial?.id ? '编辑数据连接' : step === 1 ? '选择连接类型' : '填写连接信息'}
      onClose={onClose}
    >
      {step === 1 ? (
        <div className="connector-grid">
          {Object.entries(connectionNames).map(([key, label]) => (
            <button
              className="button button-light"
              key={key}
              onClick={() => {
                setKind(key as ConnectionKind);
                setPort(String(ports[key as keyof typeof ports] || ''));
                setStep(2);
              }}
            >
              {label}
              <small>{plugins[key].streamSource ? ' · 实时源' : ''}{plugins[key].streamSink ? ' · 实时目标' : ''}</small>
            </button>
          ))}
        </div>
      ) : (
        <form
          onChange={() => setTested(false)}
          onSubmit={async (event) => {
            event.preventDefault();
            const form = new FormData(event.currentTarget);
            const field = (name: string) => String(form.get(name) || '').trim();
            setSaving(true);
            setError('');
            setTrace('');
            try {
              const config = {
                kind,
                port: isFileKind(kind) ? undefined : Number(port),
                name: field('name'),
                host: field('host') || undefined,
                bucket: field('bucket') || undefined,
                region: field('region') || undefined,
                rootDirectory: field('rootDirectory') || undefined,
                database: field('database'),
                username: field('username'),
                password: field('password'),
              };
              if ((event.nativeEvent as SubmitEvent).submitter?.getAttribute('value') === 'test') {
                const result = await send<{ error?: string; trace?: string }>('/connections/test', config);
                if (result.error) {
                  setError(result.error);
                  setTrace(result.trace || '');
                  return;
                }
                setTested(true);
              } else {
                const saved = await createConnection(config, initial?.id);
                if (tested) await send('/connections/' + saved.id + '/test').catch(() => {});
                onCreated(saved);
              }
            } catch (e) {
              setError(message(e));
              setTrace('');
            } finally {
              setSaving(false);
            }
          }}
        >
          <p className="modal-description">
            连接可供多个流程复用。文件连接在这里设置根目录，具体读写文件在流程节点中设置。
          </p>
          <label className="form-label">
            连接名称
            <input name="name" defaultValue={initial?.name} autoFocus required maxLength={120} />
          </label>
          <label className="form-label">
            连接类型
            <select
              disabled={!!initial?.id}
              value={kind}
              onChange={(event) => {
                const next = event.target.value as ConnectionKind;
                setKind(next);
                setPort(next in ports ? String(ports[next as keyof typeof ports]) : '');
              }}
            >
              {Object.entries(connectionNames).map(([value, label]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </select>
          </label>
          {plugins[kind]?.location === 'BUCKET' ? (
            <>
              <label className="form-label">
                Bucket 名称
                <input
                  name="bucket"
                  defaultValue={initial?.bucket}
                  required
                  maxLength={63}
                  placeholder="my-data-bucket"
                />
              </label>
              <label className="form-label">
                区域
                <input
                  name="region"
                  defaultValue={initial?.region}
                  required
                  maxLength={64}
                  placeholder="ap-southeast-1"
                />
              </label>
              <p className="field-hint">S3 连接配置使用运行环境身份。</p>
            </>
          ) : plugins[kind]?.location === 'LOCAL' ? (
            <label className="form-label">
                本地连接根目录
              <input
                name="rootDirectory"
                defaultValue={initial?.rootDirectory}
                required
                pattern="/.*"
                maxLength={1024}
                placeholder="/data/imports"
              />
              <small>这是文件读写的基础目录。流程节点填写相对路径，例如 orders/output.csv。请填写服务端可访问的绝对路径，使用容器时填写容器内的挂载路径。</small>
            </label>
          ) : (
            <>
              <label className="form-label">
                {plugins[kind]?.location === 'TOPIC' ? '引导 Broker 主机' : '主机地址'}
                <input
                  name="host"
                  defaultValue={initial?.host}
                  required
                  maxLength={255}
                  placeholder="主机名或 IP"
                />
              </label>
              <label className="form-label">
                端口
                <input
                  type="number"
                  required
                  min={1}
                  max={65535}
                  value={port}
                  onChange={(event) => setPort(event.target.value)}
                />
              </label>
              {plugins[kind]?.location !== 'TOPIC' && (
                <label className="form-label">
                  数据库名
                  <input name="database" defaultValue={initial?.database} required maxLength={128} />
                </label>
              )}
              <label className="form-label">
                用户名
                <input name="username" defaultValue={initial?.username} maxLength={128} />
              </label>
              <label className="form-label">
                密码（可选）
                <input
                  type="password"
                  name="password"
                  defaultValue=""
                  maxLength={512}
                  placeholder={initial?.id ? '留空则保留原密码' : '输入连接密码'}
                  autoComplete="new-password"
                />
              </label>
            </>
          )}
          {tested && <p>连接测试通过</p>}
          {error && <p role="alert">{error}</p>}
          {trace && (
            <details className="error-trace">
              <summary>查看异常堆栈</summary>
              <pre>{trace}</pre>
            </details>
          )}
          <div className="modal-actions">
            <button type="button" className="button button-light" onClick={onClose}>
              取消
            </button>
            <button value="test" className="button button-light" disabled={saving}>
              测试连接
            </button>
            <button className="button button-primary" disabled={saving}>
              保存连接
            </button>
          </div>
        </form>
      )}
    </Dialog>
  );
}
