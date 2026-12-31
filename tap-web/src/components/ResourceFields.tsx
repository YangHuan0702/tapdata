import { useState } from 'react';
import { request, type Summary } from '../api';

export const defaults = {
  jobMemory:384, jobCpu:1000, taskCpu:1000, slots:1, replicas:1, parallelism:1,
  startupSeconds:300, queueSeconds:300, idleSeconds:0,
};
let defaultTaskMemory = 256;
export async function loadDefaults() {
  const result = await request<{resources: typeof defaults; taskMemory:number}>('/resource-defaults');
  Object.assign(defaults,result.resources);
  defaultTaskMemory = result.taskMemory;
}
export function profile(resources?: string): typeof defaults {
  return { ...defaults, ...JSON.parse(resources || '{}') };
}

export default function ResourceFields({ summary, streaming, parallel }: {
  summary?: Summary; streaming: boolean; parallel: boolean;
}) {
  const [values, set] = useState(() => ({ ...profile(summary?.resources), taskMemory: summary?.taskMemory || defaultTaskMemory }));
  const [idleEnabled,toggleIdle] = useState(values.idleSeconds>0);
  const { taskMemory, ...config } = values;
  if (!parallel || !streaming) config.parallelism = 1;
  config.replicas = Math.ceil(config.parallelism / config.slots);
  if (!streaming || !idleEnabled) config.idleSeconds = 0;
  const field = (name: keyof typeof values, label: string, min: number, max: number, step = 1) =>
    <label className="form-label">{label}
      <input type="number" required min={min} max={max} step={step}
        value={values[name] || ''} onChange={e => set({...values, [name]: Number(e.target.value)})}/>
    </label>;
  return <>
    <input type="hidden" name="resources" value={JSON.stringify(config)} />
    <input type="hidden" name="taskMemory" value={taskMemory} />
    <div className="resource-fields">
      {field('jobMemory','JM 内存 (MiB)',384,768,32)}
      {field('taskMemory','每个 TM 内存 (MiB)',256,1024,32)}
      {field('jobCpu','JM CPU (毫核)',250,2000)}
      {field('taskCpu','每个 TM CPU (毫核)',250,2000)}
      {field('slots','每个 TM 的 Slot',1,4)}
      {parallel && streaming ? field('parallelism','源并行度',1,Math.min(8,4*config.slots)) :
        <label className="form-label">源并行度<input disabled value="1"/></label>}
      {field('startupSeconds','启动超时 (秒)',30,3600)}
      {field('queueSeconds','排队告警 (秒)',30,86400)}
      {streaming && <label className="form-label"><span>
        <input type="checkbox" checked={idleEnabled}
          onChange={e => {
            toggleIdle(e.target.checked);
            if (!values.idleSeconds) set({...values,idleSeconds:300});
          }}/> 无输入告警 (秒)</span>
        {idleEnabled && <input type="number" required min={90} max={86400} value={values.idleSeconds || ''}
          onChange={e => set({...values,idleSeconds:Number(e.target.value)})}/>}
      </label>}
    </div>
    <p className="info-note">{Number.isFinite(config.replicas) && config.replicas <= 4 ?
      '1 个 JM + '+ config.replicas +' 个 TM，共 '+(config.jobMemory+taskMemory*config.replicas)+' MiB · '+
        (config.jobCpu+config.taskCpu*config.replicas)+' 毫核' : '最多 4 个 TM，请降低并行度或增加 Slot'}</p>
  </>;
}
