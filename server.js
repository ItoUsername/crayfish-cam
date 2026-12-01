const http = require('http');
const { WebSocketServer } = require('ws');

const KEY = process.env.STREAM_KEY || 'change-me';
const PORT = process.env.PORT || 3000;

let camera = null;
let latest = null;
const viewers = new Set();

function tellCamera() {
  if (camera && camera.readyState === 1) camera.send(viewers.size > 0 ? '1' : '0');
}

function sendFrame(res, buf) {
  if (res.writableLength > 300000) return;
  res.write(`--frame\r\nContent-Type: image/jpeg\r\nContent-Length: ${buf.length}\r\n\r\n`);
  res.write(buf);
  res.write('\r\n');
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  const okKey = url.searchParams.get('key') === KEY;

  if (url.pathname === '/health') { res.end('ok'); return; }

  if (url.pathname === '/' && okKey) {
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(`<!DOCTYPE html><meta name=viewport content="width=device-width,initial-scale=1">
<title>Crayfish Cam</title>
<body style="margin:0;background:#000"><img style="width:100%" src="/stream?key=${KEY}"></body>`);
    return;
  }

  if (url.pathname === '/stream' && okKey) {
    res.writeHead(200, {
      'Content-Type': 'multipart/x-mixed-replace; boundary=frame',
      'Cache-Control': 'no-cache, no-store',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*'
    });
    viewers.add(res);
    tellCamera();
    if (latest) sendFrame(res, latest);
    req.on('close', () => {
      viewers.delete(res);
      if (viewers.size === 0) latest = null;
      tellCamera();
    });
    return;
  }

  res.writeHead(401); res.end('unauthorized');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/ingest' || url.searchParams.get('key') !== KEY) {
    socket.destroy(); return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    if (camera) try { camera.terminate(); } catch (e) {}
    camera = ws;
    console.log('camera connected');
    tellCamera();
    ws.on('message', (data, isBinary) => {
      if (!isBinary) return;
      latest = data;
      for (const v of viewers) sendFrame(v, data);
    });
    ws.on('close', () => { if (camera === ws) camera = null; console.log('camera disconnected'); });
    ws.on('error', () => {});
  });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
