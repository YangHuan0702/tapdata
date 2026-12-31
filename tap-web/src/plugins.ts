import { request } from './api';
import { catalog, plugins, ports, connectionNames, type Plugin } from './model';
export { plugins, ports, connectionNames } from './model';

export async function loadPlugins() {
  const entries = await request<Plugin[]>('/connections/plugins');
  for (const plugin of entries) {
    const { kind, name, port } = plugin;
    plugins[kind] = plugin;
    connectionNames[kind] = name;
    if (port) ports[kind] = port;
    catalog.push({ kind, name, category: '数据源', subtitle: name, description: name });
  }
}
