import { useEffect, useState } from 'react';
import { message, request, send, type Run } from '../api';
import { formatDate } from '../model';
import ManagementTable from './ManagementTable';
import { profile } from './ResourceFields';

type Overview = {
  totals: Record<'queued'|'running'|'critical'|'pending'|'failed'|'succeeded', number>;
  webhook: boolean;
};
type Alert = {
  id:number; name:string; executionId:string; code:string; severity:string; message:string;
  openedAt:string; acknowledgedAt?:string; resolvedAt?:string; deliveredAt?:string;
  nextAttempt?:string; attempts:number; state:string;
};
type Sample = { at:string; inputs:number; outputs:number; retries:number };

function usePolling<T>(path: string) {
  const [data, update] = useState<T>();
  const [error, fail] = useState('');
  const [revision, refresh] = useState(0);
  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    async function load() {
      try {
        const value = await request<T>(path);
        if (active) { update(value); fail(''); }
      } catch (e) {
        if (active) fail(message(e));
      } finally {
        if (active) timer = setTimeout(load, 5000);
      }
    }
    update(undefined);
    load();
    return () => { active = false; clearTimeout(timer); };
  }, [path,revision]);
  return {data, error, fail, reload: () => refresh(n => n+1)};
}

export function OverviewCards() {
  const {data, error} = usePolling<Overview>('/monitor');
  const t = data?.totals;
  return <>
    {error && <p role="alert">{error}</p>}
    <a href="#runs">执行中 / 排队 <b>{t ? t.running+' / '+t.queued : '—'}</b></a>
    <a href="#alerts">待处理 / 严重 <b>{t ? t.pending+' / '+t.critical : '—'}</b></a>
    <a href="#runs">24 小时成功 / 失败 <b>{t ? t.succeeded+' / '+t.failed : '—'}</b></a>
  </>;
}

export function Alerts({open}: {open:(id:string)=>void}) {
  const [status, change] = useState('pending');
  const {data, error, fail, reload} = usePolling<Alert[]>('/alerts?status='+status);
  const overview = usePolling<Overview>('/monitor');
  async function ack(id:number) {
    try {
      await send('/alerts/'+id+'/ack',undefined,'PUT');
      reload();
    } catch(e) { fail(message(e)); }
  }
  return <>
    {(error || overview.error) && <p role="alert">{error || overview.error}</p>}
    <ManagementTable rows={data || []} title="执行告警" emptyText={data ? '当前状态下没有告警' : '加载中…'}
      placeholder="搜索流程、告警代码或原因" rowKey={a => String(a.id)}
      searchText={a => [a.name,a.code,a.message].join(' ')}
      action={<select aria-label="告警状态" value={status} onChange={e => change(e.target.value)}>
        <option value="pending">待处理</option><option value="ack">已确认 · 最近 500 条</option>
        <option value="resolved">已恢复 · 最近 500 条</option>
      </select>}
      filters={[{ key:'severity',label:'级别',value:a=>a.severity,
        options:[{label:'严重',value:'critical'},{label:'警告',value:'warning'}] }]}
      columns={[
        {key:'name',title:'流程',render:a=>a.name},
        {key:'severity',title:'级别',render:a=>a.severity==='critical' ?
          <span className="state FAILED">严重</span> : <span className="state QUEUED">警告</span>},
        {key:'message',title:'原因',render:a=><span title={a.code}>{a.message}</span>},
        {key:'opened',title:'触发时间',render:a=>formatDate(a.openedAt)},
        {key:'handled',title:'恢复 / 确认时间',render:a=>a.resolvedAt || a.acknowledgedAt ?
          formatDate((a.resolvedAt || a.acknowledgedAt)!) : '—'},
        {key:'delivery',title:'Webhook',render:a=>a.deliveredAt ? '已送达' : !overview.data ? '—' :
          !overview.data.webhook ? '未开启' : a.attempts>=5 ? '发送失败' :
          a.acknowledgedAt || a.resolvedAt || !a.nextAttempt ? '已停止' : a.attempts ? '重试中' : '待发送'},
        {key:'actions',title:'操作',render:a=><div className="table-actions">
          <button onClick={()=>open(a.executionId)}>日志</button>
          {!a.resolvedAt && !a.acknowledgedAt && <button onClick={()=>ack(a.id)}>确认</button>}
        </div>},
      ]}/>
  </>;
}

export function RunHealth({run}:{run:Run}) {
  const {data, error} = usePolling<Sample[]>('/runs/'+run.id+'/samples');
  const samples = [...(data || [])].reverse();
  const rates = samples.slice(1).map((v,i) => {
    const prev = samples[i];
    const seconds = (Date.parse(v.at)-Date.parse(prev.at))/1000;
    if (seconds<=0 || v.retries!==prev.retries || v.inputs<prev.inputs || v.outputs<prev.outputs) return null;
    return { read:(v.inputs-prev.inputs)/seconds, write:(v.outputs-prev.outputs)/seconds };
  });
  const max = Math.max(1,...rates.map(r => r ? Math.max(r.read,r.write) : 0));
  const latest = rates[rates.length-1];
  function series(key:'read'|'write') {
    return rates.map((rate,i) => {
      if (!rate) return '';
      const x = 600*i/rates.length;
      const y = 48-46*rate[key]/max;
      return (rates[i-1] ? 'L' : 'M')+x+' '+y+' H'+600*(i+1)/rates.length;
    }).join(' ');
  }
  const p = profile(run.resources);
  return <details className="health">
    <summary>资源与吞吐 · {p.replicas} 个 TM · 源并行度 {p.parallelism}
      {latest && ' · 读取 '+latest.read.toFixed(1)+' / 写入 '+latest.write.toFixed(1)+' 行/s'}
      {run.streaming && ' · 最近检查点 '+(run.checkpointAt ? '#'+run.checkpointId+' '+formatDate(run.checkpointAt) : '暂无')}
    </summary>
    <div>JM {p.jobMemory} MiB / {p.jobCpu} 毫核 · 每个 TM {run.taskMemory} MiB / {p.taskCpu} 毫核 · {p.slots} Slot
      · 启动超时 {p.startupSeconds}s · 排队告警 {p.queueSeconds}s · 无输入告警 {p.idleSeconds ? p.idleSeconds+'s' : '关闭'}</div>
    <div>集群状态更新 {run.observedAt ? formatDate(run.observedAt) : '—'} · 输入更新 {run.inputAt ? formatDate(run.inputAt) : '—'}</div>
    {error && <p role="alert">{error}</p>}
    {rates.length ? <>
      <div>{formatDate(samples[0].at)} 至 {formatDate(samples[samples.length-1].at)} · 峰值刻度 {max.toFixed(1)} 行/s · 蓝色读取 / 绿色写入</div>
      <svg viewBox="0 0 600 50" preserveAspectRatio="none" role="img" aria-label="每秒读取与写入行数">
        {(['read','write'] as const).map((key,k)=>
          <path key={key} stroke={k ? '#16866a' : '#356bd7'} fill="none" strokeWidth={k ? 1.5 : 3} vectorEffect="non-scaling-stroke"
            d={series(key)}/>)}
      </svg>
    </> : <div>至少需两次采样才能计算吞吐，每 15 秒采样一次。</div>}
  </details>;
}
