import { useEffect, useState } from 'react';
import { request, type Run } from '../api';

type Event = { id: number; loggedAt: string; message: string };

export function elapsed(start: string, now = Date.now()) {
  const seconds = Math.max(0, Math.floor((now - Date.parse(start)) / 1000));
  return seconds < 60 ? seconds + ' 秒' : Math.floor(seconds / 60) + ' 分 ' + seconds % 60 + ' 秒';
}

export default function ExecutionLog({ run }: { run: Run }) {
  const [events, setEvents] = useState<Event[]>([]);
  const [failed, setFailed] = useState(false);
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    let active = true;
    let timer: number;
    const tick = run.finishedAt ? undefined : window.setInterval(() => setNow(Date.now()), 1000);
    async function load() {
      try {
        const next = await request<Event[]>('/runs/' + run.id + '/events');
        if (!active) return;
        setEvents(next);
        setFailed(false);
      } catch {
        if (active) setFailed(true);
      }
      if (active && !run.finishedAt) timer = window.setTimeout(load, 3000);
    }
    load();
    return () => {
      active = false;
      clearTimeout(timer);
      clearInterval(tick);
    };
  }, [run.id, run.finishedAt]);

  return (
    <section className="execution-log">
      <header>
        <strong>执行日志</strong>
        <span>{run.finishedAt ? '最近 200 条' :
          events.length ? '距上次进展 ' + elapsed(events[0].loggedAt, now) : '已等待 ' + elapsed(run.startedAt, now)}</span>
      </header>
      <small>执行 ID　{run.id}</small>
      {failed && <p role="alert">日志刷新失败，当前记录可能不完整</p>}
      {!events.length && !failed && <p>{run.progress || (run.finishedAt ? '无历史事件' : '等待调度器回报进度')}</p>}
      <ol>
        {events.map(event => (
          <li key={event.id}>
            <time dateTime={event.loggedAt} title={new Date(event.loggedAt).toLocaleString()}>
              {new Date(event.loggedAt).toLocaleTimeString('zh-CN', { hour12: false })}
            </time>
            <span>{event.message}</span>
          </li>
        ))}
      </ol>
    </section>
  );
}
