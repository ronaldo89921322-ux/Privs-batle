// groups-server.js — Sistema de grupos (salas com código) para o servidor WebSocket do BATTLE PRIVS.
// Só é necessário quando o jogo roda hospedado (WebSocket em location.host).
// Dentro do Claude (window.claude.use('room')) o cliente já sincroniza as salas sozinho.
//
// Integração (no seu servidor 'ws'):
//   const groups = require('./groups-server')();
//   wss.on('connection', ws => {
//     ws.on('message', raw => {
//       let m; try { m = JSON.parse(raw) } catch { return }
//       if (groups.handle(ws, m)) return;      // mensagens grp_* e relay das partidas de grupo
//       ...seu tratamento atual...
//     });
//     ws.on('close', () => { groups.drop(ws); ...seu código atual... });
//   });
// O id do jogador é ws.id (o mesmo enviado em {t:'hi',id}). Se não existir, o módulo cria e envia o 'hi'.
'use strict';
const AL = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
module.exports = function createGroups(opts = {}) {
  const MAX = opts.max || 12, rooms = new Map(), of = new WeakMap();
  const tx = (ws, o) => { try { if (ws.readyState === 1) ws.send(JSON.stringify(o)) } catch (e) {} };
  const gid = ws => {
    if (ws.id == null) { ws.id = ws._gid = 'g' + Math.random().toString(36).slice(2, 10); tx(ws, { t: 'hi', id: ws.id }) }
    return ws.id;
  };
  const san = (v, n) => String(v == null ? '' : v).replace(/[<>]/g, '').slice(0, n);
  const code = () => { let c; do { c = Array.from({ length: 6 }, () => AL[Math.random() * AL.length | 0]).join('') } while (rooms.has(c)); return c };
  const member = (ws, m) => ({ ws, id: gid(ws), n: san(m.n, 12) || 'Jogador', skin: Math.max(0, m.skin | 0), pro: m.pro ? 1 : 0, jt: Date.now(), inMatch: 0 });
  const pub = (r, to) => ({ t: 'grp_state', code: r.code, leader: r.leader, me: to.id, mo: r.mo, dq: r.dq, members: r.ms.map(p => ({ id: p.id, n: p.n, skin: p.skin, pro: p.pro })) });
  const push = r => r.ms.forEach(p => tx(p.ws, pub(r, p)));
  function leave(ws, msg) {
    const r = of.get(ws); if (!r) return; of.delete(ws);
    const i = r.ms.findIndex(p => p.ws === ws); if (i < 0) return;
    const p = r.ms.splice(i, 1)[0];
    endMatchFor(r, p);
    if (msg) tx(ws, { t: 'grp_left', msg });
    if (!r.ms.length) { rooms.delete(r.code); return }
    if (r.leader === p.id) r.leader = r.ms.slice().sort((a, b) => a.jt - b.jt)[0].id;   // transfere a liderança
    push(r);
  }
  function endMatchFor(r, p) {
    if (!p.inMatch || !r.match) return; p.inMatch = 0;
    const alive = r.ms.filter(q => q.inMatch);
    alive.forEach(q => tx(q.ws, { t: 'left', id: p.id }));
    if (r.match.host === p.id && alive.length) { r.match.host = alive[0].id; alive.forEach(q => tx(q.ws, { t: 'host', id: r.match.host })) }
    if (!alive.length) r.match = null;
  }
  const upd = (p, m) => { if (m.n != null) p.n = san(m.n, 12) || 'Jogador'; if (m.skin != null) p.skin = Math.max(0, m.skin | 0); p.pro = m.pro ? 1 : 0 };
  function relay(ws, r, p, m) {
    const mt = r.match; if (!mt || !p.inMatch) return false;
    const others = r.ms.filter(q => q !== p && q.inMatch), id = p.id, T = m.t;
    const to = (q, o) => q && tx(q.ws, o);
    if (T === 'p') others.forEach(q => to(q, Object.assign({}, m, { id })));
    else if (T === 'f' || T === 'pk' || T === 'sc' || T === 'bcp' || T === 'bcd' || T === 'bcx') others.forEach(q => to(q, m));
    else if (T === 'b') { if (mt.host === id) others.forEach(q => to(q, m)) }
    else if (T === 'dmg') to(others.find(q => q.id === m.to), { t: 'dmg', from: id, d: m.d, bot: m.bot ? 1 : 0 });
    else if (T === 'hit') to(others.find(q => q.id === mt.host), { t: 'hit', i: m.i, d: m.d, from: id });
    else if (T === 'd') others.forEach(q => to(q, { t: 'd', id, by: m.by }));
    else if (T === 'em') others.forEach(q => to(q, { t: 'em', id, k: m.k }));
    else if (T === 'rv') others.forEach(q => to(q, { t: 'rv', id, a: m.a, i: m.i, p: m.p }));
    else if (T === 'leave') endMatchFor(r, p);
    else return false;
    return true;
  }
  return {
    rooms,
    handle(ws, m) {
      if (!m || typeof m.t !== 'string') return false;
      const r0 = of.get(ws);
      if (m.t.indexOf('grp_') !== 0) { const p = r0 && r0.ms.find(q => q.ws === ws); return !!(p && p.inMatch && relay(ws, r0, p, m)) }
      switch (m.t) {
        case 'grp_create': {
          if (r0) leave(ws);
          const r = { code: code(), ms: [], leader: null, mo: 0, dq: 0, match: null }, p = member(ws, m);
          r.ms.push(p); r.leader = p.id; rooms.set(r.code, r); of.set(ws, r); push(r); break }
        case 'grp_join': {
          const c = san(m.code, 8).toUpperCase().replace(/[^A-Z0-9]/g, ''), r = rooms.get(c);
          if (!r) return tx(ws, { t: 'grp_err', msg: 'Código inválido ou sala inexistente' }), true;
          if (r0 === r) return push(r), true;
          if (r.ms.length >= MAX) return tx(ws, { t: 'grp_err', msg: 'Sala lotada (' + MAX + '/' + MAX + ')' }), true;
          if (r0) leave(ws);
          r.ms.push(member(ws, m)); of.set(ws, r); push(r); break }
        case 'grp_leave': leave(ws); break;
        case 'grp_kick': {
          if (!r0 || r0.leader !== gid(ws)) break;
          const q = r0.ms.find(x => x.id === m.id); if (!q || q.ws === ws) break;
          leave(q.ws, 'Você foi removido da sala pelo líder'); break }
        case 'grp_upd': {
          const p = r0 && r0.ms.find(q => q.ws === ws); if (!p) break;
          upd(p, m); if (r0.leader === p.id) { r0.mo = m.mo | 0; r0.dq = m.dq ? 1 : 0 } push(r0); break }
        case 'grp_start': {
          if (!r0 || r0.leader !== gid(ws) || r0.match) break;
          const mdn = m.mdn | 0, ord = [r0.ms.find(q => q.ws === ws)].concat(r0.ms.filter(q => q.ws !== ws));
          if (mdn === 4 && ord.length !== 2) return tx(ws, { t: 'grp_err', msg: 'O modo 1x1 precisa de exatamente 2 jogadores' }), true;
          const seed = (Math.random() * 1e9) | 0, ps = ord.map(p => ({ id: p.id, n: p.n, skin: p.skin, pro: p.pro }));
          r0.match = { host: ord[0].id }; ord.forEach(p => { p.inMatch = 1 });
          const out = { t: 'grp_start', seed, mdn, dq: m.dq ? 1 : 0, c: m.c ? 1 : 0, ps };
          ord.forEach(p => tx(p.ws, out)); break }
        default: return false;
      }
      return true;
    },
    drop(ws) { leave(ws) }
  };
};
