'use strict';
const http = require('http');
const net = require('net');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const UUID = (process.env.UUID || '1fcdbf0c-a30a-405b-aa3e-bdc7e23d9b59').toLowerCase();
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

function loadNodes(req) {
  // nodes.json: [{"host":"xxx.up.railway.app","remark":"美国加利福尼亚机房"}, ...]
  // Empty list (before domains are known): fall back to this service's own host.
  try {
    const list = JSON.parse(fs.readFileSync(path.join(__dirname, 'nodes.json'), 'utf8'));
    if (Array.isArray(list) && list.length) return list;
  } catch (_) {}
  const host = (req.headers.host || `localhost:${PORT}`).split(':')[0];
  return [{ host, remark: 'Railway节点' }];
}

function nodeLink({ host, remark }) {
  const q = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    type: 'ws',
    host,
    sni: host,
    path: '/ws',
  });
  return `vless://${UUID}@${host}:443?${q.toString()}#${encodeURIComponent(remark)}`;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
  } else if (url.pathname === '/sub') {
    const links = loadNodes(req).map(nodeLink).join('\n');
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(Buffer.from(links, 'utf8').toString('base64'));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

// VLESS over WebSocket (TCP command only).
// Header: ver(1) uuid(16) addonsLen(1) addons command(1) port(2 BE)
//         addrType(1) addr payload...
wss.on('connection', (ws) => {
  let stage = 'header';
  let buf = Buffer.alloc(0);
  let remote = null;

  const fail = () => {
    try { ws.close(); } catch (_) {}
    if (remote) remote.destroy();
  };

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (stage === 'relay') {
      if (remote && !remote.destroyed) remote.write(chunk);
      return;
    }
    buf = Buffer.concat([buf, chunk]);
    // Need at least ver+uuid+addonsLen
    if (buf.length < 18) return;
    const version = buf[0];
    if (!buf.subarray(1, 17).equals(UUID_BYTES)) return fail();
    const addonsLen = buf[17];
    const cmdOff = 18 + addonsLen;
    if (buf.length < cmdOff + 1 + 2 + 1) return;
    const command = buf[cmdOff];
    if (command !== 1) return fail(); // 1 = TCP
    const port = buf.readUInt16BE(cmdOff + 1);
    const addrType = buf[cmdOff + 3];
    let addrOff = cmdOff + 4;
    let host;
    if (addrType === 1) { // IPv4
      if (buf.length < addrOff + 4) return;
      host = [...buf.subarray(addrOff, addrOff + 4)].join('.');
      addrOff += 4;
    } else if (addrType === 2) { // domain
      if (buf.length < addrOff + 1) return;
      const len = buf[addrOff];
      if (buf.length < addrOff + 1 + len) return;
      host = buf.subarray(addrOff + 1, addrOff + 1 + len).toString('utf8');
      addrOff += 1 + len;
    } else if (addrType === 3) { // IPv6
      if (buf.length < addrOff + 16) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(addrOff + i).toString(16));
      host = parts.join(':');
      addrOff += 16;
    } else {
      return fail();
    }
    const payload = buf.subarray(addrOff);
    stage = 'relay';
    buf = Buffer.alloc(0);

    remote = net.connect(port, host, () => {
      // VLESS response header: version + addonsLen(0)
      if (ws.readyState === ws.OPEN) ws.send(Buffer.from([version, 0]));
      if (payload.length) remote.write(payload);
    });
    remote.on('data', (d) => {
      if (ws.readyState === ws.OPEN) ws.send(d);
    });
    remote.on('error', fail);
    remote.on('close', () => { try { ws.close(); } catch (_) {} });
  });

  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', fail);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`listening on ${PORT}`);
});
