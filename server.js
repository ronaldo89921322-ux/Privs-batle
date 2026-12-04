'use strict';
/* ============================================================
   BATTLE PRIVS — servidor multiplayer em tempo real
   HTTP (serve o index.html) + WebSocket na MESMA porta.

   Protocolo (o mesmo que o index.html já usa):
     cliente -> servidor : join, leave, p, b, f, dmg, hit, d, pk, sc,
                           em, rv, bcp, bcd, bcx
     servidor -> cliente : hi, lobby, start, p, b, f, dmg, hit, d, pk, sc,
                           em, rv, bcp, bcd, bcx, left, host

   Modelo: o servidor faz matchmaking (salas por modo), sorteia a seed
   do mapa e retransmite (relay) os eventos entre os jogadores da
   partida. O 1º jogador da sala é o "host" e simula os bots; se ele
   sair, o servidor passa o host para o próximo.
   ============================================================ */

const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

/* ---------- configuração (variáveis de ambiente) ---------- */
const PORT = parseInt(process.env.PORT, 10) || 3000;
const HOST = process.env.HOST || '0.0.0.0';
const LOBBY_SECONDS = parseInt(process.env.LOBBY_SECONDS, 10) || 15;
const MAX_CONNECTIONS = parseInt(process.env.MAX_CONNECTIONS, 10) || 3000;
const MAX_PER_IP = parseInt(process.env.MAX_PER_IP, 10) || 12;
const TRUST_PROXY = process.env.TRUST_PROXY !== '0';
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '')
  .split(',').map(s => s.trim()).filter(Boolean);
const INDEX_PATH = path.join(__dirname, 'index.html');

/* limite de mensagens por conexão (token bucket) */
const BUCKET_MAX = 160;
const BUCKET_REFILL = 110; // mensagens por segundo

/* ---------- arquivo estático (index.html em cache + gzip) ---------- */
let cache = null;
function getIndex() {
  const st = fs.statSync(INDEX_PATH);
  if (!cache || cache.mtime !== st.mtimeMs) {
    const raw = fs.readFileSync(INDEX_PATH);
    cache = {
      mtime: st.mtimeMs,
      raw,
      gz: zlib.gzipSync(raw, { level: 9 }),
      etag: '"' + crypto.createHash('sha1').update(raw).digest('hex').slice(0, 20) + '"'
    };
  }
  return cache;
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { Allow: 'GET, HEAD' });
    return res.end();
  }
  if (url === '/' || url === '/index.html') {
    let f;
    try { f = getIndex(); } catch (e) {
      res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('index.html não encontrado ao lado do server.js');
    }
    if (req.headers['if-none-match'] === f.etag) {
      res.writeHead(304, { ETag: f.etag });
      return res.end();
    }
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const body = gz ? f.gz : f.raw;
    const h = {
      'Content-Type': 'text/html; charset=utf-8',
      'Content-Length': body.length,
      'Cache-Control': 'no-cache',
      'ETag': f.etag,
      'Vary': 'Accept-Encoding',
      'X-Content-Type-Options': 'nosniff'
    };
    if (gz) h['Content-Encoding'] = 'gzip';
    res.writeHead(200, h);
    return res.end(req.method === 'HEAD' ? undefined : body);
  }
  if (url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({
      ok: true,
      players: players.size,
      queues: queues.size,
      matches: matches.size
    }));
  }
  if (url === '/favicon.ico') { res.writeHead(204); return res.end(); }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('404');
});

const wss = new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: false });

/* ---------- estado ---------- */
const players = new Map();  // id -> player
const queues = new Map();   // chave do modo -> fila de espera
const matches = new Map();  // id -> partida
const ipCount = new Map();  // ip -> conexões

/* ---------- utilidades ---------- */
// ids começam com letra: evita que "0000" == 0 no cliente (comparação frouxa)
const newId = () => {
  let id;
  do { id = 'p' + crypto.randomBytes(4).toString('hex'); } while (players.has(id) || matches.has(id));
  return id;
};
const isNum = v => typeof v === 'number' && Number.isFinite(v);
const num = (v, lim) => (isNum(v) && Math.abs(v) <= (lim || 5000)) ? v : null;
const int = (v, lo, hi) => (Number.isInteger(v) && v >= lo && v <= hi) ? v : null;
const kid = v => (typeof v === 'string' && v.length > 0 && v.length <= 40) ? v
  : (isNum(v) && Math.abs(v) < 1e12 ? v : null);
const v3 = a => (Array.isArray(a) && a.length === 3 && a.every(x => num(x) !== null))
  ? [a[0], a[1], a[2]] : null;
const cleanName = s => {
  s = String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f<>&"'`\\]/g, '').trim().slice(0, 12);
  return s || 'Jogador';
};

function clientIp(req) {
  if (TRUST_PROXY) {
    const x = req.headers['x-forwarded-for'];
    if (x) return String(x).split(',')[0].trim();
  }
  return req.socket.remoteAddress || '?';
}

function sendTo(p, str, droppable) {
  const ws = p.ws;
  if (ws.readyState !== 1) return;
  if (droppable && ws.bufferedAmount > 256 * 1024) return; // cliente lento: pula pacotes de posição
  ws.send(str);
}
const sendObj = (p, o) => sendTo(p, JSON.stringify(o), false);
function bcast(match, from, o, droppable) {
  const s = JSON.stringify(o);
  for (const p of match.players.values()) if (p !== from) sendTo(p, s, droppable);
}

/* ---------- matchmaking ---------- */
// limite de jogadores reais por sala (o resto é preenchido com bots no cliente)
function capFor(o) { return o.du ? 2 : o.m === 5 ? 20 : o.m === 0 ? 24 : 12; }

function pushLobby(q) {
  const msg = JSON.stringify({ t: 'lobby', left: q.o.du ? 0 : Math.max(0, q.left), n: q.players.length });
  for (const p of q.players) sendTo(p, msg);
}

function joinQueue(p, m) {
  leave(p);
  p.name = cleanName(m.n);
  p.skin = int(m.skin, 0, 255) ?? 0;
  p.pro = m.pro ? 1 : 0;
  p.cc = m.cc ? 1 : 0;
  const o = {
    m: int(m.m, 0, 5) ?? 0,
    c: m.c ? 1 : 0,
    l: m.l ? 1 : 0,
    du: m.du ? 1 : 0,
    dq: m.dq ? 1 : 0
  };
  const key = [o.m, o.c, o.l, o.du, o.dq].join('|');
  let q = queues.get(key);
  if (!q) {
    q = { key, o, players: [], left: LOBBY_SECONDS, timer: null };
    queues.set(key, q);
  }
  q.players.push(p);
  p.queue = q;

  if (q.players.length >= capFor(o)) return startMatch(q);       // sala cheia: começa já
  if (o.du) {                                                      // 1x1: começa quando houver 2
    if (q.players.length >= 2) return startMatch(q);
  } else if (!q.timer) {                                           // demais: contagem de 15s
    q.left = LOBBY_SECONDS;
    q.timer = setInterval(() => {
      q.left--;
      if (q.left <= 0) startMatch(q); else pushLobby(q);
    }, 1000);
  }
  pushLobby(q);
}

function startMatch(q) {
  clearInterval(q.timer);
  q.timer = null;
  const list = q.players.filter(p => p.ws.readyState === 1);
  q.players = list;
  if (!list.length) { queues.delete(q.key); return; }
  if (q.o.du && list.length < 2) {                                // alguém caiu: continua esperando
    pushLobby(q);
    return;
  }
  queues.delete(q.key);

  const match = { id: newId(), o: q.o, players: new Map(), host: list[0].id, born: Date.now() };
  for (const p of list) { p.queue = null; p.match = match; match.players.set(p.id, p); }
  matches.set(match.id, match);

  const seed = crypto.randomInt(1, 1000000000);
  const startMsg = JSON.stringify({
    t: 'start',
    seed,
    c: q.o.c,
    du: q.o.du,
    dq: q.o.dq,
    host: match.host,
    ps: list.map(p => ({ id: p.id, n: p.name, skin: p.skin, pro: p.pro, cc: p.cc }))
  });
  for (const p of list) sendTo(p, startMsg);
  console.log(`[match] ${match.id} modo=${q.key} jogadores=${list.length}`);
}

function leave(p) {
  const q = p.queue;
  if (q) {
    p.queue = null;
    const i = q.players.indexOf(p);
    if (i >= 0) q.players.splice(i, 1);
    if (!q.players.length) { clearInterval(q.timer); queues.delete(q.key); }
    else pushLobby(q);
  }
  const m = p.match;
  if (m) {
    p.match = null;
    m.players.delete(p.id);
    if (!m.players.size) { matches.delete(m.id); return; }
    bcast(m, null, { t: 'left', id: p.id });
    if (m.host === p.id) {                                         // migração de host
      m.host = m.players.keys().next().value;
      bcast(m, null, { t: 'host', id: m.host });
    }
  }
}

/* ---------- mensagens do jogo ---------- */
const H = Object.create(null);

H.join = (p, m) => joinQueue(p, m);
H.leave = p => leave(p);

// posição do jogador (~20/s)
H.p = (p, m) => {
  const mt = p.match; if (!mt) return;
  const x = num(m.x), y = num(m.y), z = num(m.z);
  if (x === null || y === null || z === null) return;
  bcast(mt, p, {
    t: 'p', id: p.id, x, y, z,
    yaw: num(m.yaw, 1000) ?? 0,
    w: int(m.w, -1, 99) ?? 0,
    n: m.n ? 1 : 0,
    c: m.c ? 1 : 0
  }, true);
};

// bots (somente o host pode enviar)
H.b = (p, m) => {
  const mt = p.match;
  if (!mt || mt.host !== p.id || !Array.isArray(m.a) || m.a.length > 64) return;
  const a = [];
  for (const e of m.a) {
    if (!Array.isArray(e) || e.length < 6 || e.length > 10) return;
    const r = [];
    for (const v of e) { if (num(v) === null) return; r.push(v); }
    a.push(r);
  }
  bcast(mt, p, { t: 'b', a }, true);
};

// tiro / rastro da bala
H.f = (p, m) => {
  const mt = p.match; if (!mt) return;
  const a = v3(m.a), b = v3(m.b);
  if (!a || !b) return;
  bcast(mt, p, { t: 'f', a, b, w: m.w == null ? -1 : (int(m.w, -1, 99) ?? -1) });
};

// dano em outro jogador
H.dmg = (p, m) => {
  const mt = p.match; if (!mt) return;
  const to = typeof m.to === 'string' ? mt.players.get(m.to) : null;
  const d = num(m.d, 1000);
  if (!to || to === p || d === null || d < 0) return;
  sendObj(to, { t: 'dmg', from: p.id, d, bot: m.bot ? 1 : 0 });
};

// dano em bot (quem processa é o host)
H.hit = (p, m) => {
  const mt = p.match; if (!mt) return;
  const host = mt.players.get(mt.host);
  const i = int(m.i, 0, 500), d = num(m.d, 1000);
  if (!host || host === p || i === null || d === null || d < 0) return;
  sendObj(host, { t: 'hit', i, d, from: p.id });
};

// morte
H.d = (p, m) => {
  const mt = p.match; if (!mt) return;
  const by = (typeof m.by === 'string' && mt.players.has(m.by)) ? m.by : 0;
  bcast(mt, p, { t: 'd', id: p.id, by });
};

// loot pego / item especial
H.pk = (p, m) => {
  const mt = p.match, i = int(m.i, 0, 100000);
  if (!mt || i === null) return;
  bcast(mt, p, { t: 'pk', i });
};
H.sc = (p, m) => {
  const mt = p.match, i = int(m.i, 0, 100000);
  if (!mt || i === null) return;
  bcast(mt, p, { t: 'sc', i });
};

// emote
H.em = (p, m) => {
  const mt = p.match, k = int(m.k, 0, 3);
  if (!mt || k === null) return;
  bcast(mt, p, { t: 'em', id: p.id, k });
};

// reviver colega (duo)
H.rv = (p, m) => {
  const mt = p.match; if (!mt) return;
  const a = m.a ? 1 : 0;
  const i = a ? int(m.i, 0, 500) : (typeof m.i === 'string' && m.i.length <= 40 ? m.i : null);
  const pos = v3(m.p);
  if (i === null || !pos) return;
  bcast(mt, p, { t: 'rv', id: p.id, a, i, p: pos });
};

// barricadas (o "id" aqui é o da barricada, não do jogador)
H.bcp = (p, m) => {
  const mt = p.match; if (!mt) return;
  const id = kid(m.id), o = kid(m.o), x = num(m.x), z = num(m.z), a = num(m.a, 1000);
  if (id === null || o === null || x === null || z === null || a === null) return;
  bcast(mt, p, { t: 'bcp', id, x, z, a, y: num(m.y) ?? 0, o });
};
H.bcd = (p, m) => {
  const mt = p.match, id = kid(m.id), d = num(m.d, 10000);
  if (!mt || id === null || d === null) return;
  bcast(mt, p, { t: 'bcd', id, d });
};
H.bcx = (p, m) => {
  const mt = p.match, id = kid(m.id);
  if (!mt || id === null) return;
  bcast(mt, p, { t: 'bcx', id });
};

function onMessage(p, raw, isBinary) {
  if (isBinary) return;
  const now = Date.now();
  p.tokens = Math.min(BUCKET_MAX, p.tokens + (now - p.tAt) * BUCKET_REFILL / 1000);
  p.tAt = now;
  if (p.tokens < 1) { if (++p.drops > 600) p.ws.terminate(); return; }
  p.tokens--;
  let m;
  try { m = JSON.parse(raw.toString()); } catch (e) { return; }
  if (!m || typeof m !== 'object' || typeof m.t !== 'string') return;
  const h = H[m.t];
  if (h) { try { h(p, m); } catch (e) { console.error('[erro]', m.t, e.message); } }
}

/* ---------- conexões ---------- */
wss.on('connection', (ws, req) => {
  const origin = req.headers.origin;
  if (ALLOWED_ORIGINS.length && origin && !ALLOWED_ORIGINS.includes(origin)) {
    ws.close(1008, 'origin');
    return;
  }
  const ip = clientIp(req);
  if (players.size >= MAX_CONNECTIONS || (ipCount.get(ip) || 0) >= MAX_PER_IP) {
    ws.close(1013, 'busy');
    return;
  }
  ipCount.set(ip, (ipCount.get(ip) || 0) + 1);

  const p = {
    id: newId(), ws, ip,
    name: 'Jogador', skin: 0, pro: 0, cc: 0,
    queue: null, match: null,
    tokens: BUCKET_MAX, tAt: Date.now(), drops: 0, alive: true
  };
  players.set(p.id, p);

  ws.on('pong', () => { p.alive = true; });
  ws.on('message', (d, bin) => onMessage(p, d, bin));
  ws.on('error', () => {});
  ws.on('close', () => {
    leave(p);
    players.delete(p.id);
    const n = (ipCount.get(ip) || 1) - 1;
    if (n <= 0) ipCount.delete(ip); else ipCount.set(ip, n);
  });

  sendObj(p, { t: 'hi', id: p.id });
});

// heartbeat: derruba conexões mortas (e mantém vivas atrás de proxies)
const hb = setInterval(() => {
  for (const p of players.values()) {
    if (!p.alive) { p.ws.terminate(); continue; }
    p.alive = false;
    try { p.ws.ping(); } catch (e) { /* ignora */ }
  }
}, 25000);
hb.unref();

/* ---------- start / shutdown ---------- */
function shutdown() {
  console.log('[server] encerrando...');
  clearInterval(hb);
  for (const p of players.values()) { try { p.ws.close(1001, 'restart'); } catch (e) { /* ignora */ } }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}

if (require.main === module) {
  server.listen(PORT, HOST, () => console.log(`[server] BATTLE PRIVS online em http://${HOST}:${PORT}`));
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

module.exports = { server, wss, state: { players, queues, matches } };
