import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';

const ROOT = join(import.meta.dirname, 'public');
const PORT = Number(process.env.PORT) || 5173;

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
};

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    let pathname = decodeURIComponent(url.pathname);
    if (pathname === '/') pathname = '/index.html';

    // 引擎模块位于工作区根目录，作为 /engine.js 暴露给页面（public/app.js 以 ../engine.js 引用）
    if (pathname === '/engine.js') {
      const data = await readFile(join(import.meta.dirname, 'engine.js'));
      res.writeHead(200, { 'Content-Type': MIME['.js'] });
      res.end(data);
      return;
    }

    const filePath = normalize(join(ROOT, pathname));
    if (!filePath.startsWith(ROOT)) {
      res.writeHead(403).end('Forbidden');
      return;
    }
    const data = await readFile(filePath);
    res.writeHead(200, { 'Content-Type': MIME[extname(filePath)] ?? 'application/octet-stream' });
    res.end(data);
  } catch (err) {
    if (err.code === 'ENOENT') {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }).end('Not Found');
    } else {
      res.writeHead(500).end(`Server Error: ${err.message}`);
    }
  }
});

server.listen(PORT, () => {
  console.log(`会话窗口调试台已启动: http://localhost:${PORT}`);
});
