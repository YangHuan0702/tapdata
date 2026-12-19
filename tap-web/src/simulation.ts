import type { FlowEdge, FlowNode } from './model';

/** One simulated second. Disabled/disconnected processors cannot emit records. */
export function advanceEdges(nodes: FlowNode[], edges: FlowEdge[], speed = 1, now = Date.now()): FlowEdge[] {
  const rates = new Map<string, number>();
  const visiting = new Set<string>();
  const rateFor = (id: string): number => {
    if (rates.has(id)) return rates.get(id)!;
    const node = nodes.find(n => n.id === id);
    if (!node?.data.enabled || visiting.has(id)) return 0;
    visiting.add(id);
    let rate: number;
    if (node.data.category === '数据源') {
      const baseline = node.data.kind === 'kafka' ? 856 : 1248;
      rate = Math.round((baseline + Math.sin(now / 4000 + nodes.indexOf(node)) * 52) * speed);
    } else {
      rate = edges.filter(edge => edge.target === id).reduce((sum, edge) => sum + rateFor(edge.source), 0);
      if (node.data.kind === 'filter') rate = Math.floor(rate * .999);
    }
    visiting.delete(id);
    rates.set(id, rate);
    return rate;
  };
  return edges.map(edge => {
    const rate = nodes.find(node => node.id === edge.target)?.data.enabled ? rateFor(edge.source) : 0;
    return { ...edge, data: { ...edge.data!, total: (edge.data?.total || 0) + rate, rate, running: rate > 0 } };
  });
}
