// STICK CHESS ranked server: matchmaking queue, 10 minute clocks, Elo ratings.
// Serves the game from ./public and speaks WebSocket on the same port at /ws.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import { Chess } from 'chess.js';

const DIR = path.dirname(fileURLToPath(import.meta.url));
const PORT = +process.env.PORT || 10000;
const DATA_DIR = process.env.DATA_DIR || path.join(DIR, 'data');
const DB_FILE = path.join(DATA_DIR, 'players.json');
const CLOCK_MS = 10 * 60 * 1000;      // 10 minutes each
const QUEUE_FALLBACK_MS = 7000;       // no human after 7 s -> local opponent
const FIRST_MOVE_MS = 30000;          // abort if a side never makes its first move
const RECONNECT_MS = 45000;           // grace period after a disconnect
const START_ELO = 1000;
const ADMIN_KEY = process.env.ADMIN_KEY || 'ezwin'; // admin console key (override with the ADMIN_KEY env var on Render)

// ---------- players (rating store) ----------
fs.mkdirSync(DATA_DIR, { recursive: true });
let DB = {};
try { DB = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch { DB = {}; }
let dirty = false;
setInterval(() => { if (!dirty) return; dirty = false; fs.writeFile(DB_FILE + '.tmp', JSON.stringify(DB), e => { if (!e) fs.rename(DB_FILE + '.tmp', DB_FILE, () => { }); }); }, 3000);
const hashKey = k => crypto.createHash('sha256').update(String(k)).digest('hex');
function player(id, key) {
  let p = DB[id];
  if (!p) { p = DB[id] = { key: hashKey(key), elo: START_ELO, games: 0, w: 0, l: 0, d: 0, peak: START_ELO, name: 'Player' }; dirty = true; }
  return p.key === hashKey(key) ? p : null;
}
const kFactor = p => p.games < 30 ? 40 : p.elo >= 2000 ? 16 : 24;
const expected = (a, b) => 1 / (1 + Math.pow(10, (b - a) / 400));
function rate(p, oppElo, score) {
  const d = Math.round(kFactor(p) * (score - expected(p.elo, oppElo)));
  p.elo = Math.max(100, p.elo + d); p.games++; p.peak = Math.max(p.peak, p.elo);
  if (score === 1) p.w++; else if (score === 0) p.l++; else p.d++;
  dirty = true; return d;
}
const pubStats = p => ({ elo: p.elo, games: p.games, w: p.w, l: p.l, d: p.d, peak: p.peak });

// ---------- connections ----------
const clients = new Map(); // id -> { ws, p, name, id, game, queuedAt }
const queue = [];          // client ids waiting
const games = new Map();   // gid -> game
const awayGame = new Map(); // id -> gid of a running game the player dropped out of
const rooms = new Map();    // invite code -> { code, host, at } for friend matches
const ROOM_MS = 10 * 60 * 1000; // an unused invite expires after 10 minutes
const newCode = () => { let c; do { c = Array.from(crypto.randomBytes(5), b => 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[b % 32]).join(''); } while (rooms.has(c)); return c; };
setInterval(() => { const now = Date.now(); for (const [k, r] of rooms) if (now - r.at > ROOM_MS) rooms.delete(k); }, 30000);
let topCache = null; // sorted leaderboard, rebuilt at most every 5 s
const send = (c, m) => { if (c && c.ws && c.ws.readyState === 1) c.ws.send(JSON.stringify(m)); };
const clean = s => String(s || '').replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u2028-\u202e\u2060-\u206f\ufeff]/g, '').trim().slice(0, 16) || 'Player';

function unqueue(id) { const i = queue.indexOf(id); if (i >= 0) queue.splice(i, 1); }
function tryMatch() {
  // pair the two closest-rated players whose rating windows overlap (window grows while waiting)
  const now = Date.now();
  for (let i = 0; i < queue.length; i++) {
    const a = clients.get(queue[i]); if (!a) continue;
    let best = -1, bestGap = 1e9;
    for (let j = i + 1; j < queue.length; j++) {
      const b = clients.get(queue[j]); if (!b) continue;
      const gap = Math.abs(a.p.elo - b.p.elo), win = Math.min(150 + (now - Math.min(a.queuedAt, b.queuedAt)) / 10, 800);
      if (gap <= win && gap < bestGap) { best = j; bestGap = gap; }
    }
    if (best >= 0) { const b = clients.get(queue[best]); unqueue(a.id); unqueue(b.id); startGame(a, b); return tryMatch(); }
  }
}
setInterval(() => {
  tryMatch();
  const now = Date.now();
  for (const id of queue.slice()) {
    const c = clients.get(id); if (!c) { unqueue(id); continue; }
    if (now - c.queuedAt >= QUEUE_FALLBACK_MS) { unqueue(id); send(c, { t: 'match', local: true, color: Math.random() < .5 ? 0 : 1, clock: CLOCK_MS, me: { name: c.name, ...pubStats(c.p) } }); }
  }
}, 250);

// ---------- games ----------
function startGame(a, b, friendly, whiteFirst) {
  const flip = whiteFirst ? true : Math.random() < .5, white = flip ? a : b, black = flip ? b : a;
  const g = { friendly: !!friendly, rematch: [false, false], id: crypto.randomUUID(), chess: new Chess(), ids: [white.id, black.id], names: [white.name, black.name], elos: [white.p.elo, black.p.elo], clock: [CLOCK_MS, CLOCK_MS], turnAt: Date.now(), moves: [], over: null, drawOffer: -1, away: [0, 0], timer: null, awayTimer: [null, null] };
  games.set(g.id, g); white.game = g.id; black.game = g.id;
  for (const c of [0, 1]) send(clients.get(g.ids[c]), matchMsg(g, c));
  arm(g);
}
function matchMsg(g, c) { return { t: 'match', friendly: g.friendly, gid: g.id, color: c, clock: CLOCK_MS, opp: { name: g.names[1 - c], elo: g.elos[1 - c] }, me: { name: g.names[c], ...pubStats(DB[g.ids[c]]) } }; }
const side = g => g.chess.turn() === 'w' ? 0 : 1;
function liveClock(g) { const c = g.clock.slice(); if (!g.over) c[side(g)] -= Date.now() - g.turnAt; return c.map(x => Math.max(0, x)); }
function arm(g) {
  clearTimeout(g.timer); if (g.over) return;
  const s = side(g);
  if (g.moves.length < 2) { g.timer = setTimeout(() => finish(g, g.moves.length === 0 ? 'abort' : 'abort', -1), FIRST_MOVE_MS); return; }
  g.timer = setTimeout(() => { const c = liveClock(g); if (c[s] <= 0) finish(g, 'time', 1 - s); else arm(g); }, Math.max(50, g.clock[s] - (Date.now() - g.turnAt) + 20));
}
function both(g, m) { for (const id of g.ids) send(clients.get(id), m); }
function finish(g, why, winner) {
  if (g.over) return; clearTimeout(g.timer); g.awayTimer.forEach(clearTimeout);
  g.clock = liveClock(g); g.over = { why, winner };
  const deltas = [0, 0], rated = why !== 'abort' && !g.friendly;
  if (rated) {
    const pw = DB[g.ids[0]], pb = DB[g.ids[1]], ew = pw.elo, eb = pb.elo;
    const sw = winner === 0 ? 1 : winner === 1 ? 0 : .5;
    deltas[0] = rate(pw, eb, sw); deltas[1] = rate(pb, ew, 1 - sw);
  }
  for (const c of [0, 1]) { const cl = clients.get(g.ids[c]); send(cl, { t: 'end', gid: g.id, why, winner, delta: deltas[c], stats: pubStats(DB[g.ids[c]]), clock: g.clock }); if (cl && cl.game === g.id) cl.game = null; if (awayGame.get(g.ids[c]) === g.id) awayGame.delete(g.ids[c]); }
  setTimeout(() => games.delete(g.id), g.friendly ? 10 * 60000 : 60000);
}
function gameOverCheck(g) {
  const ch = g.chess;
  if (ch.isCheckmate()) return finish(g, 'mate', 1 - side(g));
  if (ch.isStalemate()) return finish(g, 'stalemate', -1);
  if (ch.isInsufficientMaterial()) return finish(g, 'material', -1);
  if (ch.isThreefoldRepetition()) return finish(g, 'repetition', -1);
  if (ch.isDraw()) return finish(g, 'fifty', -1);
}
function onMove(c, g, u) {
  const me = g.ids.indexOf(c.id); if (me < 0 || g.over) return;
  if (side(g) !== me) return send(c, { t: 'err', msg: 'not your turn' });
  const now = Date.now(), spent = now - g.turnAt;
  if (g.moves.length >= 2 && g.clock[me] - spent <= 0) return finish(g, 'time', 1 - me);
  let mv; try { mv = g.chess.move({ from: u.slice(0, 2), to: u.slice(2, 4), promotion: u[4] || undefined }); } catch { mv = null; }
  if (!mv) return send(c, { t: 'sync', gid: g.id, moves: g.moves, clock: liveClock(g), turn: side(g) });
  if (g.moves.length >= 2) g.clock[me] -= spent;
  g.turnAt = now; g.moves.push(u); if (g.drawOffer === 1 - me) g.drawOffer = -1; else if (g.drawOffer === me) g.drawOffer = -1;
  both(g, { t: 'move', gid: g.id, u, n: g.moves.length, clock: g.clock.slice(), turn: side(g) });
  gameOverCheck(g); arm(g);
}

// ---------- message handling ----------
function onMsg(c, m) {
  const g = c.game ? games.get(c.game) : null;
  switch (m.t) {
    case 'queue': if (g && !g.over) return; for (const [k, r] of rooms) if (r.host === c.id) rooms.delete(k); if (!queue.includes(c.id)) { c.queuedAt = Date.now(); queue.push(c.id); } send(c, { t: 'queued', size: queue.length }); tryMatch(); break;
    case 'cancel': unqueue(c.id); for (const [k, r] of rooms) if (r.host === c.id) rooms.delete(k); send(c, { t: 'cancelled' }); break;
    case 'room': { // make a private invite code for a friend match
      if (g && !g.over) return; unqueue(c.id); for (const [k, r] of rooms) if (r.host === c.id) rooms.delete(k);
      const code = newCode(); rooms.set(code, { code, host: c.id, at: Date.now() }); send(c, { t: 'roomMade', code }); break;
    }
    case 'join': { // join a friend's invite code
      const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8), r = rooms.get(code);
      if (!r) return send(c, { t: 'roomErr', msg: 'That invite is not open any more.' });
      if (r.host === c.id) return send(c, { t: 'roomErr', msg: 'That is your own invite. Send the link to a friend.' });
      const host = clients.get(r.host); if (!host) return send(c, { t: 'roomErr', msg: 'Your friend is offline right now.' });
      if (host.game && games.get(host.game) && !games.get(host.game).over) return send(c, { t: 'roomErr', msg: 'Your friend is already in a game.' });
      rooms.delete(code); unqueue(c.id); unqueue(host.id); startGame(host, c, true); break;
    }
    case 'rematch': { // friend matches: both press rematch, colors swap
      const og = games.get(m.gid); if (!og || !og.over || !og.friendly) return; const me = og.ids.indexOf(c.id); if (me < 0 || og.rematch[me] === 'done') return;
      og.rematch[me] = true; const other = clients.get(og.ids[1 - me]);
      if (!other) return send(c, { t: 'roomErr', msg: 'Your friend left.' });
      if (og.rematch[1 - me] === true) { og.rematch = ['done', 'done']; startGame(clients.get(og.ids[1]), clients.get(og.ids[0]), true, true); }
      else send(other, { t: 'rematchAsk' });
      break;
    }
    case 'move': if (g && m.gid === g.id && typeof m.u === 'string' && /^[a-h][1-8][a-h][1-8][qrbn]?$/.test(m.u)) onMove(c, g, m.u); break;
    case 'resign': if (g && !g.over) finish(g, 'resign', 1 - g.ids.indexOf(c.id)); break;
    case 'abort': if (g && !g.over && g.moves.length < 2) finish(g, 'abort', -1); break;
    case 'draw': if (g && !g.over) { const me = g.ids.indexOf(c.id); if (g.drawOffer === 1 - me) finish(g, 'agreed', -1); else if (g.drawOffer !== me) { g.drawOffer = me; send(clients.get(g.ids[1 - me]), { t: 'drawOffer' }); } } break;
    case 'drawNo': if (g && !g.over) { const me = g.ids.indexOf(c.id); if (g.drawOffer === 1 - me) { g.drawOffer = -1; send(clients.get(g.ids[1 - me]), { t: 'drawDeclined' }); } } break;
    case 'emote': if (g && typeof m.k === 'string' && m.k.length <= 24) { const now = Date.now(); if (now - (c.lastEmote || 0) < 1200) return; c.lastEmote = now; send(clients.get(g.ids[1 - g.ids.indexOf(c.id)]), { t: 'emote', k: m.k }); } break;
    case 'localResult': { // result of a game against a local opponent (no human was found)
      const s = +m.score, oe = +m.oppElo;
      if (![0, .5, 1].includes(s) || !(oe > 0 && oe < 4000) || Math.abs(oe - c.p.elo) > 300) return;
      if (Date.now() - (c.lastLocal || 0) < 20000) return; c.lastLocal = Date.now();
      const d = rate(c.p, oe, s); send(c, { t: 'rated', delta: d, stats: pubStats(c.p) }); break;
    }
    case 'name': c.name = clean(m.name); c.p.name = c.name; dirty = true; break;
    case 'ping': send(c, { t: 'pong', at: m.at }); break;
    case 'top': { // leaderboard: top 10 by rating plus your own place
      const now = Date.now(); if (now - (c.lastTop || 0) < 1500) return; c.lastTop = now;
      if (!topCache || now - topCache.at > 5000) topCache = { at: now, list: Object.entries(DB).filter(([, p]) => p.games > 0).sort((a, b) => b[1].elo - a[1].elo || b[1].games - a[1].games) };
      const list = topCache.list, rank = list.findIndex(([id]) => id === c.id) + 1;
      send(c, { t: 'top', top: list.slice(0, 10).map(([id, p]) => ({ name: p.name || 'Player', elo: p.elo, games: p.games, me: id === c.id })), rank, total: list.length, me: { name: c.name, ...pubStats(c.p) } }); break;
    }
    case 'admin': { // admin console commands; only with the right key
      const now = Date.now(); if (now - (c.lastAdmin || 0) < 400) return; c.lastAdmin = now;
      if (!ADMIN_KEY || typeof m.key !== 'string' || m.key !== ADMIN_KEY) return send(c, { t: 'adminRes', ok: false, msg: ADMIN_KEY ? 'wrong key' : 'ADMIN_KEY is not set on the server' });
      const all = [...clients.values()];
      const bc = msg => { let n = 0; for (const x of all) { send(x, msg); n++; } return n; };
      if (m.cmd === 'stats') return send(c, { t: 'adminRes', ok: true, msg: `online ${clients.size}, queue ${queue.length}, live games ${games.size}, rated players ${Object.keys(DB).length}` });
      if (m.cmd === 'announce') { const text = String(m.arg || '').slice(0, 120); if (!text) return; return send(c, { t: 'adminRes', ok: true, msg: 'announced to ' + bc({ t: 'broadcast', kind: 'announce', text }) + ' players' }); }
      if (m.cmd === 'gift') { const n = Math.max(1, Math.min(100000, Math.floor(+m.arg || 0))); return send(c, { t: 'adminRes', ok: true, msg: `gave ${n} coins to ` + bc({ t: 'broadcast', kind: 'gift', n, id: crypto.randomUUID() }) + ' players' }); }
      if (m.cmd === 'party') return send(c, { t: 'adminRes', ok: true, msg: 'party for ' + bc({ t: 'broadcast', kind: 'party' }) + ' players' });
      if (m.cmd === 'setelo') { const n = Math.max(100, Math.min(3500, Math.floor(+m.arg || 0))); c.p.elo = n; c.p.peak = Math.max(c.p.peak, n); dirty = true; send(c, { t: 'rated', delta: 0, stats: pubStats(c.p) }); return send(c, { t: 'adminRes', ok: true, msg: 'your rating is now ' + n }); }
      return send(c, { t: 'adminRes', ok: false, msg: 'unknown command' });
    }
  }
}

const server = http.createServer((req, res) => {
  const url = decodeURIComponent((req.url || '/').split('?')[0]);
  if (url === '/health') { res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*', 'cache-control': 'no-store' }); return res.end(JSON.stringify({ ok: true, online: clients.size, queue: queue.length, games: games.size })); }
  const file = path.join(DIR, 'public', url === '/' ? 'index.html' : path.normalize(url).replace(/^(\.\.[\/\\])+/, ''));
  if (!file.startsWith(path.join(DIR, 'public'))) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (e, buf) => {
    if (e) { res.writeHead(404); return res.end('not found'); }
    const ext = path.extname(file).toLowerCase();
    res.writeHead(200, { 'content-type': { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.png': 'image/png', '.jpg': 'image/jpeg', '.gif': 'image/gif' }[ext] || 'application/octet-stream' });
    res.end(buf);
  });
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4096 });
wss.on('connection', ws => {
  let c = null; ws.isAlive = true; ws.on('pong', () => ws.isAlive = true);
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!c) {
      if (m.t !== 'hello' || typeof m.id !== 'string' || typeof m.key !== 'string' || m.id.length > 64 || m.key.length > 128) return ws.close();
      const p = player(m.id, m.key); if (!p) { ws.send(JSON.stringify({ t: 'err', msg: 'bad key' })); return ws.close(); }
      const old = clients.get(m.id); if (old && old.ws !== ws) { try { old.ws.close(); } catch { } }
      c = { ws, p, id: m.id, name: clean(m.name), game: old ? old.game : (awayGame.get(m.id) || null), queuedAt: 0 }; awayGame.delete(m.id); p.name = c.name;
      clients.set(m.id, c);
      send(c, { t: 'welcome', stats: pubStats(p), online: clients.size });
      const g = c.game && games.get(c.game);
      if (g && !g.over) { // reconnected into a running game
        const me = g.ids.indexOf(c.id); clearTimeout(g.awayTimer[me]); g.away[me] = 0;
        send(c, { ...matchMsg(g, me), t: 'resume', moves: g.moves, clockNow: liveClock(g), turn: side(g), drawOffer: g.drawOffer === 1 - me });
        send(clients.get(g.ids[1 - me]), { t: 'oppBack' });
      }
      return;
    }
    onMsg(c, m);
  });
  ws.on('close', () => {
    if (!c || clients.get(c.id) !== c) return;
    clients.delete(c.id); unqueue(c.id);
    const g = c.game && games.get(c.game);
    if (g && !g.over) {
      const me = g.ids.indexOf(c.id); g.away[me] = Date.now();
      send(clients.get(g.ids[1 - me]), { t: 'oppAway', secs: RECONNECT_MS / 1000 });
      g.awayTimer[me] = setTimeout(() => { if (!clients.has(c.id)) finish(g, g.moves.length < 2 ? 'abort' : 'abandon', 1 - me); }, RECONNECT_MS);
      awayGame.set(c.id, g.id);
    }
  });
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); }), 25000);
server.listen(PORT, () => console.log('STICK CHESS server on :' + PORT));
