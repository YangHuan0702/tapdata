import { loadDefaults } from './components/ResourceFields';
import React from 'react';
import ReactDOM from 'react-dom/client';
import '@xyflow/react/dist/style.css';
import './styles.css';
import './studio.css';

import { loadPlugins } from './plugins';

const root = ReactDOM.createRoot(document.getElementById('root')!);
Promise.all([loadPlugins(),loadDefaults()]).then(async () => {
  const { default: App } = await import('./App');
  root.render(<React.StrictMode><App /></React.StrictMode>);
}).catch(() => root.render(<p role="alert">连接器或资源配置加载失败，请检查后端版本和网络。<button onClick={() => location.reload()}>重试</button></p>));
