const http = require('node:http');
const net = require('node:net');
const { WebSocketServer, createWebSocketStream } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const UUID_STR = (process.env.UUID || '0bad0b8c-2825-4553-88be-5c7e66e04c85').replace(/-/g, '').toLowerCase();
const UUID_BYTES = Buffer.from(UUID_STR, 'hex');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('OK\n');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const path = (req.url || '').split('?')[0];
  if (path !== '/vless-argo' && path !== '/vless-ws') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws, req) => {
  ws.once('message', (msg) => {
    try {
      const buf = Buffer.isBuffer(msg) ? msg : Buffer.from(msg);
      if (buf.length < 24) { ws.close(); return; }
      const version = buf[0];
      if (!buf.subarray(1, 17).equals(UUID_BYTES)) { ws.close(); return; }
      let idx = 18 + buf[17];
      if (buf.length < idx + 4) { ws.close(); return; }
      const cmd = buf[idx++];
      if (cmd !== 1) { ws.close(); return; }
      const port = buf.readUInt16BE(idx);
      idx += 2;
      const atyp = buf[idx++];
      let host = '';
      if (atyp === 1) {
        if (buf.length < idx + 4) { ws.close(); return; }
        host = `${buf[idx]}.${buf[idx + 1]}.${buf[idx + 2]}.${buf[idx + 3]}`;
        idx += 4;
      } else if (atyp === 2) {
        const len = buf[idx++];
        if (buf.length < idx + len) { ws.close(); return; }
        host = buf.subarray(idx, idx + len).toString('utf8');
        idx += len;
      } else if (atyp === 3) {
        if (buf.length < idx + 16) { ws.close(); return; }
        const parts = [];
        for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(idx + i).toString(16));
        host = parts.join(':');
        idx += 16;
      } else {
        ws.close();
        return;
      }

      const initialData = buf.subarray(idx);
      const tcp = net.createConnection({ host, port }, () => {
        ws.send(Buffer.from([version, 0]), (err) => {
          if (err) { tcp.destroy(); return; }
          if (initialData.length > 0) tcp.write(initialData);
          const wsStream = createWebSocketStream(ws);
          wsStream.on('error', () => tcp.destroy());
          tcp.on('error', () => wsStream.destroy());
          wsStream.pipe(tcp).pipe(wsStream);
        });
      });
      tcp.on('error', () => ws.close());
    } catch {
      ws.close();
    }
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Server listening on 0.0.0.0:${PORT}`);
});
