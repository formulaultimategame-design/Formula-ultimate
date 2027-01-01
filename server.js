// Formula Ultimate – online server (bez závislostí, jen Node.js)
// Spuštění: node server.js   → http://localhost:8067
// Rozdává index.html a spojuje hráče do místností (SSE + POST). Ranked závody řídí ranked.js (musí ležet vedle).
const http = require('http'), fs = require('fs'), path = require('path'), os = require('os');
const crypto = require('crypto');
const PORT = +process.env.PORT || 8067, DIR = __dirname, MAXP = 16;
const MAXROOMS = 300, MAXCONN = 24, MAXPRES = 24000; // strop: místností, spojení z jedné adresy, znaků v údajích jednoho hráče
process.on('uncaughtException', e => console.error('chyba', e && e.message));
process.on('unhandledRejection', e => console.error('chyba', e && e.message));
const rooms = new Map(); // name -> {peers: Map(id -> {presence, v, t}), clients: Map(id -> res), timer}

function room(name) {
  let r = rooms.get(name);
  if (!r) { if (rooms.size >= MAXROOMS) return null; r = { nm: name, peers: new Map(), clients: new Map(), timer: null, last: 0 }; rooms.set(name, r); }
  return r;
}
// Rozdíl od minulé zprávy: jen změněné údaje. Dostávají ho hry, které si o něj řeknou (&d=1), jinak by 12 aut zahltilo telefon.
function delta(r) {
  const peers = [];
  for (const [id, p] of r.peers) { const c = p.chg; if (!c || !c.size) continue; const d = {}; for (const k of c) d[k] = p.presence[k] === undefined ? null : p.presence[k]; peers.push({ peer: id, v: p.v, d }); }
  return 'data: ' + JSON.stringify({ d: 1, ids: [...r.peers.keys()], peers }) + '\n\n';
}
function snapshot(r) {
  const peers = [];
  for (const [id, p] of r.peers) peers.push({ peer: id, presence: p.presence, v: p.v });
  return 'data: ' + JSON.stringify({ peers }) + '\n\n';
}
// Rozesílání max. ~30× za sekundu na místnost (sloučí rychlé změny do jedné zprávy)
function broadcast(r) {
  if (r.timer) return;
  const wait = Math.max(0, (r.peers.size > 8 && r.rk ? 50 : 33) - (Date.now() - r.last));
  r.timer = setTimeout(() => {
    r.timer = null; r.last = Date.now();
    let full = '', part = '';
  for (const res of r.clients.values()) { try {
      // komu síť nestíhá, tomu se zprávy nehromadí: počká a pak dostane rovnou celý současný stav
      if (res.writableLength > 48e3) { res.fuL = 1; r.late = 1; continue; }
      if (res.fuL) { res.fuL = 0; res.write(full || (full = snapshot(r))); continue; }
      res.write(res.fuD ? part || (part = delta(r)) : full || (full = snapshot(r)));
    } catch (e) {} }
    for (const p of r.peers.values()) if (p.chg) p.chg.clear();
    if (r.late) { r.late = 0; setTimeout(() => { if (rooms.get(r.nm) === r) broadcast(r); }, 120).unref(); }
  }, wait);
}
function drop(name, id) {
  const r = rooms.get(name); if (!r) return;
  r.peers.delete(id); const c = r.clients.get(id);
  if (c) { r.clients.delete(id); try { c.end(); } catch (e) {} }
  if (!r.peers.size && !r.clients.size) { if (r.timer) clearTimeout(r.timer); rooms.delete(name); }
  else broadcast(r);
}
const clean = s => (typeof s === 'string' ? s : '').slice(0, 48).replace(/[^\w@.\-]/g, '');
// Hráče v místnosti určuje veřejné id, měnit nebo odpojit ho smí jen ten, kdo zná jeho tajný klíč.
const keyOf = s => { const k = typeof s === 'string' ? s.slice(0, 80) : ''; return k ? crypto.createHash('sha256').update(k).digest('hex') : ''; };
const PRK = new Set(['me', 'ev', 'host', 'hub', 'car', 'hit', 'ai', 'sc', 'wt', 'rv', 'rm', 'af']);
// Omezení počtu požadavků: klíč -> {n, t}
const hits = new Map();
function rate(k, max, ms) { const now = Date.now(); let h = hits.get(k); if (!h || now - h.t > ms) { h = { n: 0, t: now, ms }; hits.set(k, h); } return ++h.n > max; }
const conns = new Map();
setInterval(() => { const now = Date.now(); for (const [k, h] of hits) if (now - h.t > h.ms) hits.delete(k); for (const [k, f] of fails) if (now - f.t > 10 * 60e3) fails.delete(k); for (const [k, t] of lbRate) if (now - t > 5e3) lbRate.delete(k);
  for (const [n, r] of rooms) for (const [id, p] of r.peers) if (!p.srv && !r.clients.has(id) && now - p.t > 20e3) drop(n, id); }, 15e3).unref();
// Adresa hráče. Hlavičku X-Forwarded-For si může klient vymyslet, proto má přednost údaj od Cloudflare a pak poslední položka od proxy.
function ipOf(req) {
  const sock = String(req.socket.remoteAddress || ''); if (!process.env.RENDER && !process.env.TRUST_PROXY) return sock;
  const h = req.headers, one = h['cf-connecting-ip'] || h['true-client-ip']; if (one) return String(one).slice(0, 64);
  const x = String(h['x-forwarded-for'] || '').split(',').map(s => s.trim()).filter(Boolean); return (x[x.length - 1] || sock).slice(0, 64);
}


// ---------------- účty hráčů (registrace, přihlášení, uložený progres) ----------------
// Trvalé uložení: nastav proměnné UPSTASH_REDIS_REST_URL a UPSTASH_REDIS_REST_TOKEN (bezplatná databáze Upstash Redis).
// Bez nich se účty ukládají do souboru fu-accounts.json vedle server.js (na bezplatném Renderu se při restartu smaže).
const UP_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/+$/, ''), UP_TOK = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const DB_FILE = path.join(process.env.DATA_DIR || DIR, 'fu-accounts.json');
let FILEDB = null, saveT = null;
function fileDb() { if (!FILEDB) { try { FILEDB = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch (e) { FILEDB = {}; } } return FILEDB; }
function fileSave() { clearTimeout(saveT); saveT = setTimeout(() => { fs.writeFile(DB_FILE + '.tmp', JSON.stringify(FILEDB), e => { if (!e) fs.rename(DB_FILE + '.tmp', DB_FILE, () => {}); }); }, 400); }
async function redis(cmd) {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
}
const KV = {
  async get(k) { if (UP_URL) return redis(['GET', k]); const d = fileDb(); return k in d ? d[k] : null; },
  async setnx(k, v) { if (UP_URL) return (await redis(['SET', k, v, 'NX'])) === 'OK'; const d = fileDb(); if (k in d) return false; d[k] = v; fileSave(); return true; },
  async set(k, v) { if (UP_URL) return redis(['SET', k, v]); fileDb()[k] = v; fileSave(); },
  async setex(k, v, s) { if (UP_URL) return redis(['SET', k, v, 'EX', s]); fileDb()[k] = v; fileSave(); },
  async del(k) { if (UP_URL) return redis(['DEL', k]); delete fileDb()[k]; fileSave(); },
  async hdel(k, f) { if (UP_URL) return redis(['HDEL', k, f]); const d = fileDb(); if (d[k]) { delete d[k][f]; fileSave(); } },
  async hset(k, f, v) { if (UP_URL) return redis(['HSET', k, f, v]); const d = fileDb(); (d[k] = d[k] || {})[f] = v; fileSave(); },
  async hgetall(k) {
    if (UP_URL) { const a = await redis(['HGETALL', k]), o = {}; if (Array.isArray(a)) for (let i = 0; i < a.length; i += 2) o[a[i]] = a[i + 1]; else if (a) Object.assign(o, a); return o; }
    return Object.assign({}, fileDb()[k] || {});
  }
};
const scryptP = (p, salt) => new Promise((res, rej) => crypto.scrypt(p, salt, 64, (e, k) => e ? rej(e) : res(k)));
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const UNAME = /^[A-Za-z0-9_.\-]{3,16}$/, PKEY = /^(f67c|f67|f67p|fu_cfg|fu_dev|fu_tut|fu_acc|fu_gh_[\w.\-]+)$/;
const fails = new Map(); // ip -> {n, t}
function limited(ip) { const f = fails.get(ip); if (!f) return false; if (Date.now() - f.t > 10 * 60e3) { fails.delete(ip); return false; } return f.n >= 20; }
function failed(ip) { const f = fails.get(ip) || { n: 0, t: Date.now() }; f.n++; fails.set(ip, f); }
const TOKD = 90; // přihlášení platí 90 dní od posledního použití
async function newToken(u) { const t = crypto.randomBytes(32).toString('hex'); await KV.setex('fu:t:' + sha(t), u + '|' + Date.now(), TOKD * 86400); return t; }
const whoC = new Map(); // ověřené přihlášení se 2 minuty pamatuje, ať se databáze neptá při každém dotazu
async function who(tok) {
  if (typeof tok !== 'string' || !/^[0-9a-f]{64}$/.test(tok)) return null; const k = 'fu:t:' + sha(tok), h = whoC.get(k); if (h && Date.now() - h.t < 12e4) return h.u; const v = await KV.get(k); if (!v) { whoC.delete(k); return null; }
  const [u, t] = String(v).split('|'), age = Date.now() - (+t || 0); if (t && age > TOKD * 864e5) { await KV.del(k); return null; }
  if (!t || age > 864e5) await KV.setex(k, u + '|' + Date.now(), TOKD * 86400); if (whoC.size > 2000) whoC.clear(); whoC.set(k, { u, t: Date.now() }); return u;
}
// Nejkratší uvěřitelný čas kola podle trati (sekundy). Čas posílá hra hráče, takže server umí odmítnout jen nesmysl.
const MINT = {0:24,31:50,32:43,33:60,34:67,35:40,37:47,38:55,39:59,40:46,41:55,42:57,43:55,44:61,45:44,46:50,47:60,48:50,49:48,50:48,51:51,52:60,53:55,54:60,55:56,76:57};
// Správce hry: jméno účtu z proměnné ADMIN_USER. Právo ověřuje jen server, při každém požadavku znovu.
const ADMIN = (process.env.ADMIN_USER || '').trim().toLowerCase();
const num = (v, m = 1e9) => { v = +v; return v > 0 && Number.isFinite(v) ? Math.min(m, Math.round(v * 10) / 10) : 0; };
const obj = o => (o && typeof o === 'object' && !Array.isArray(o) ? o : {});
const parse = s => { try { return obj(JSON.parse(s)); } catch (e) { return {}; } };
const sec = v => { v = +v; return v > 0 && v < 1e5 ? Math.round(v * 1000) / 1000 : 0; }, one = (v, l) => (l.includes(v) ? v : '');
let admW = 0; // kdy měl správce naposledy otevřený přehled: hráči pak posílají stav častěji
function statOf(o, name) { // z hry hráče se berou jen známé údaje v rozumných mezích
  o = obj(o); const r = { n: name, nat: /^[a-z]{2}$/.test(o.nat) ? o.nat : '', c: String(o.c || '').replace(/[^A-Za-zÁ-ž0-9]/g, '').slice(0, 3), dev: o.dev === 'm' ? 'm' : 'p', p: o.p ? 1 : 0, s: Date.now(), f: Math.min(Date.now(), +o.f || Date.now()), tr: {}, d: {}, rd: [] };
  for (const k of ['la', 'cr', 'on', 'mi', 'km', 'op', 'ra', 'wi', 'po', 'ac']) r[k] = num(o[k]);
  for (const k of Object.keys(obj(o.tr)).slice(0, 60)) if (k !== '__proto__') r.tr[k.slice(0, 40)] = num(o.tr[k]);
  for (const k of Object.keys(obj(o.d)).sort().slice(-30)) if (/^\d{4}-\d\d-\d\d$/.test(k)) r.d[k] = num(o.d[k], 1440);
  // živý stav, peníze, rekordy a poslední události (jen pro přehled správce)
  for (const k of ['nc', 'np', 'pt', 'dn', 'ti']) r[k] = num(o[k]); r.off = o.off ? 1 : 0; if (o.mo !== undefined) r.mo = num(o.mo);
  if (Array.isArray(o.up)) r.up = o.up.slice(0, 4).map(v => num(v, 5));
  r.bt = {}; for (const k of Object.keys(obj(o.bt)).slice(0, 60)) if (/^\d{1,2}$/.test(k)) r.bt[k] = sec(o.bt[k]);
  const td = obj(o.td); if (/^\d{4}-\d\d-\d\d$/.test(td.d)) { r.td = { d: td.d }; for (const k of ['la', 'cr', 'km', 'mi', 'fi']) r.td[k] = num(td[k]); }
  const l = obj(o.lv), on = Number.isInteger(l.i) && l.i >= 0 && l.i < 100; r.lv = on ? { i: l.i, se: one(l.se, ['r', 'q', 'f', 'tt']), kn: one(l.kn, ['o', 'c', 'w', 's']), ps: num(l.ps, 99), nn: num(l.nn, 99), la: num(l.la, 999), ls: num(l.ls, 999), u: Math.min(1, Math.max(0, +l.u || 0)), v: num(l.v, 130), x: l.x ? 1 : 0, pz: l.pz ? 1 : 0, ra: l.ra ? 1 : 0, l: num(l.l, 20000) } : { i: -1, w: /^[a-z]$/.test(l.w) ? l.w : 'm' };
  r.ev = (Array.isArray(o.ev) ? o.ev : []).slice(-30).map(e => { e = obj(e); const q = { t: Math.min(Date.now(), num(e.t, 1e14)), k: /^[a-z]$/.test(e.k) ? e.k : '' }; if (e.a !== undefined) q.a = num(e.a); if (e.b !== undefined) q.b = typeof e.b === 'string' ? one(e.b, ['r', 'q', 'f', 'tt']) : sec(e.b); if (e.c !== undefined) q.c = typeof e.c === 'string' ? one(e.c, ['o', 'c', 'w', 's']) : num(e.c); return q; }).filter(e => e.k);
  if (Array.isArray(o.rd)) r.rd = o.rd.filter(x => /^m[0-9a-z]{6,24}$/.test(x)).slice(-40);
  return r;
}
// Zprávy čtou hry každých 15 s, proto se drží v paměti a z databáze se berou jen po změně nebo po minutě.
let msgC = null, msgT = 0; const msgNew = () => { msgC = null; };
const msgs = async () => { if (msgC && Date.now() - msgT < 6e4) return msgC.slice(); const a = await KV.hgetall('fu:adm:msg'); msgT = Date.now(); return msgC = Object.keys(a).map(id => Object.assign(parse(a[id]), { id })).filter(m => m.t).sort((x, y) => y.ts - x.ts); };
// hry s otevřeným spojením se na novou zprávu zeptají hned, nečekají na další kolo
const bells = new Set();
const nudge = () => { const t = 'data: {"nb":1}\n\n'; for (const res of bells) { try { if (res.writableLength < 4e3) res.write(t); } catch (e) {} } for (const r of rooms.values()) for (const res of r.clients.values()) { try { if (res.writableLength < 48e3) res.write(t); } catch (e) {} } };
// Ligové livery darované správcem: v ranked je pak soupeři uvidí, i když ligu hráč nevyhrál.
let glC = null; const glLoad = async () => { if (!glC) { const a = await KV.hgetall('fu:adm:liv'); if (!glC) glC = new Map(Object.entries(a)); } return glC; };
const glAdd = async (to, l) => { await glLoad(); for (const x of to === 'all' ? ['*'] : to) { const v = glC.get(x) || ''; if (!v.includes(l[1])) { glC.set(x, v + l[1]); await KV.hset('fu:adm:liv', x, v + l[1]); } } };
const gifted = (u, i) => !!glC && ((glC.get(u) || '') + (glC.get('*') || '')).includes(String(i));
const boot = Date.now(), accI = new Map(), arrL = []; // účet -> {n, c: kdy vznikl, s: kdy se naposledy ozval}
async function accIn(u) { let a = accI.get(u); if (!a) { const o = parse(await KV.get('fu:u:' + u)); a = { n: String(o.n || u).slice(0, 16), c: +o.c || 0, s: 0 }; if (accI.size > 5000) accI.clear(); accI.set(u, a); } return a; }
async function seen(u) { const a = await accIn(u), n = Date.now(); if (n - a.s > 6e5 && n - boot > 45e3 && u !== ADMIN) { arrL.push({ id: u, n: NMF(a.n) ? 'Jezdec' : a.n, t: n, nw: n - a.c < 36e5 ? 1 : 0 }); while (arrL.length > 20) arrL.shift(); } a.s = n; return a; }
let welC = null, welT = 0; const wel = async () => { if (!welC || Date.now() - welT > 6e4) { const o = parse((await KV.hgetall('fu:adm:wel')).on); welT = Date.now(); welC = { on: o.on ? 1 : 0, cs: String(o.cs || ''), en: String(o.en || ''), ts: +o.ts || 0, f: String(o.f || '') }; } return welC; };
async function admin(u, d) {
  if (!ADMIN || u !== ADMIN) return { err: 'forbidden' };
  if (d.op === 'get') { admW = Date.now(); const a = await KV.hgetall('fu:adm:st'); await tagLoad(); const b = await KV.hgetall('fu:adm:bug'); await cbLoad(); const rv = await KV.hgetall('fu:adm:rev'); return { rp: await rpAll(), rv: Object.keys(rv).map(id => Object.assign(parse(rv[id]), { id })).sort((x, y) => y.ts - x.ts), wl: await wel(), cb: [...cbC], b: Object.keys(b).map(id => Object.assign(parse(b[id]), { id })).sort((x, y) => y.ts - x.ts), p: Object.keys(a).map(id => Object.assign(parse(a[id]), { id, tag: tagC.get(id) || '', pi: picC.get(id) || '' })), pw: await (async () => { const w = await picW(), o = []; for (const x of Object.keys(w)) if (w[x].d) o.push({ id: x, n: String(parse(await KV.get('fu:u:' + x)).n || x).slice(0, 16), d: w[x].d, ts: w[x].t }); return o.sort((x, y) => x.ts - y.ts).slice(0, 60); })(), m: (await msgs()).slice(0, 100) }; }
  if (d.op === 'send') {
    const t = (typeof d.t === 'string' ? d.t : '').trim().slice(0, 200), g = obj(d.g); if (!t) return { err: 'bad' };
    let to = 'all'; if (d.to !== null && d.to !== undefined) { if (!Array.isArray(d.to)) return { err: 'bad' }; const a = await KV.hgetall('fu:adm:st'); to = [...new Set(d.to)].filter(x => typeof x === 'string' && Object.prototype.hasOwnProperty.call(a, x)).slice(0, 500); if (!to.length) return { err: 'bad' }; }
    const old = await msgs(); for (const m of old.slice(199)) await KV.hdel('fu:adm:msg', m.id);
    const id = 'm' + Date.now().toString(36) + crypto.randomBytes(4).toString('hex'), f = String(parse(await KV.get('fu:u:' + u)).n || u).slice(0, 16);
    await KV.hset('fu:adm:msg', id, JSON.stringify({ t, to, from: u, f, g: { m: Math.floor(num(g.m, 100000)), c: [0, 1, 2, 3].includes(g.c) ? g.c : null, l: typeof g.l === 'string' && /^(og|xm|r[0-5]|c([0-7]|1[0-8])_[0-4])$/.test(g.l) ? g.l : null, p: Array.isArray(g.p) && [[0, 8], [0, 4], [1, 20]].every(([a, b], i) => Number.isInteger(g.p[i]) && g.p[i] >= a && g.p[i] <= b) ? g.p.slice(0, 3) : null }, ts: Date.now() })); if (typeof g.l === 'string' && /^r[0-5]$/.test(g.l)) await glAdd(to, g.l); msgNew(); nudge(); return { ok: 1, id };
  }
  if (d.op === 'wel') { const cs = txt(d.cs, 200), en = txt(d.en, 200), w = await wel(); if (d.on && !cs && !en) return { err: 'bad' }; const o = { on: d.on ? 1 : 0, cs, en, ts: d.on ? (w.on && w.ts || Date.now()) : 0, f: (await accIn(u)).n }; await KV.hset('fu:adm:wel', 'on', JSON.stringify(o)); welC = o; welT = Date.now(); return { ok: 1, w: o }; }
  if (d.op === 'repx' || d.op === 'repdel') { const x = typeof d.id === 'string' ? d.id : ''; for (const o of await rpAll()) if (o.u === x) { if (d.op === 'repdel') await rpDel(o.id); else if (!o.x && o.ts <= (+d.ts || 0)) { o.x = 1; const { id, ...v } = o; await KV.hset('fu:adm:rep', id, JSON.stringify(v)); } } return { ok: 1 }; }
  if (d.op === 'pbl' || d.op === 'pbr') { const x = typeof d.id === 'string' ? d.id : ''; if (!UNAME.test(x) || !(await KV.get('fu:u:' + x))) return { err: 'bad' }; const a = await KV.hgetall('fu:pb:' + x);
    if (d.op === 'pbl') return { ok: 1, l: Object.keys(a).sort((p, q) => parseInt(q) - parseInt(p)).map(f => ({ f, ts: parseInt(f) || 0, w: f.endsWith('w') ? 1 : 0, ...pgSum(parse(a[f]).v) })) };
    const f = typeof d.f === 'string' && Object.prototype.hasOwnProperty.call(a, d.f) ? d.f : '', b = f && parse(a[f]).v; if (typeof b !== 'string') return { err: 'bad' };
    return pgLock(x, async () => { const o = parse((await KV.hgetall('fu:p:' + x)).f67c); if (typeof o.v === 'string') await pgBack(x, o, 1); await KV.hset('fu:p:' + x, 'f67c', JSON.stringify({ v: b, t: Math.max(Date.now(), (+o.t || 0) + 1), rs: 1 })); return { ok: 1 }; }); }
  if (d.op === 'revdel') { if (typeof d.id === 'string') await KV.hdel('fu:adm:rev', d.id.slice(0, 40)); return { ok: 1 }; }
  if (d.op === 'cban') { const x = typeof d.id === 'string' ? d.id : ''; if (!UNAME.test(x) || x === u || !(await KV.get('fu:u:' + x))) return { err: 'bad' }; await cbLoad(); if (d.on) { cbC.add(x); await KV.hset('fu:adm:cban', x, String(Date.now())); } else { cbC.delete(x); await KV.hdel('fu:adm:cban', x); } return { ok: 1, on: d.on ? 1 : 0 }; }
  if (d.op === 'gift') { giftOn = { og: d.og ? 1 : 0, code: d.code ? 1 : 0 }; giftT = Date.now(); await KV.hset('fu:adm:gift', 'on', JSON.stringify(giftOn)); return { ok: 1, on: giftOn }; }
  if (d.op === 'gar') { const x = typeof d.id === 'string' ? d.id : ''; if (!UNAME.test(x) || !(await KV.get('fu:u:' + x))) return { err: 'bad' }; let rw = []; if (RK) try { const j = await RK.api('rkme', { n: x }, 'sprava'); rw = j && j.p && j.p.rw || []; } catch (e) {} return { ok: 1, g: await garage(x, rw) }; }
  if (d.op === 'badge') return ident(u, d) ? { ok: 1 } : { err: 'bad' };
  if (d.op === 'tag') { const x = typeof d.id === 'string' ? d.id : '', t = txt(d.t, 12).replace(/[^\p{L}\p{N} ._\-]/gu, '').trim(); if (!x || !(await KV.get('fu:u:' + x))) return { err: 'bad' }; await tagLoad(); if (t) { tagC.set(x, t); await KV.hset('fu:adm:tag', x, t); } else { tagC.delete(x); await KV.hdel('fu:adm:tag', x); } for (const [id, a] of admP) if (a.u === x) badge(id); return { ok: 1, tag: t }; }
  if (d.op === 'picok' || d.op === 'picno' || d.op === 'picdel') { // u schválení se posílá i čas, aby správce neschválil jiný obrázek, než viděl
    const x = typeof d.id === 'string' ? d.id : ''; await picLoad(); if (d.op === 'picdel') { if (!picC.has(x)) return { err: 'bad' }; await picPut(x, ''); await KV.hset('fu:picw', x, JSON.stringify({ no: 1, t: Date.now() })); return { ok: 1 }; }
    const w = (await picW())[x]; if (!w || !w.d || w.t !== d.ts) return { err: 'old' }; if (d.op === 'picok') await picYes(x, w.d); else await KV.hset('fu:picw', x, JSON.stringify({ no: 1, t: Date.now() })); return { ok: 1 };
  }
  if (d.op === 'bugx' || d.op === 'bugdel') { const id = typeof d.id === 'string' ? d.id : '', b = parse((await KV.hgetall('fu:adm:bug'))[id]); if (!b.ts) return { err: 'bad' }; if (d.op === 'bugdel') await KV.hdel('fu:adm:bug', id); else await KV.hset('fu:adm:bug', id, JSON.stringify(Object.assign(b, { x: d.x ? 1 : 0 }))); return { ok: 1 }; }
  if (d.op === 'spec') { const id = typeof d.id === 'string' ? d.id : ''; if (id === u || !(await KV.get('fu:u:' + id))) return { err: 'bad' }; const c = spyOf(id) || 'wt-' + crypto.randomBytes(10).toString('hex'); spies.set(id, { c, t: Date.now() }); return { ok: 1, c }; }
  if (d.op === 'unspec') { spies.delete(d.id); return { ok: 1 }; }
  if (d.op === 'ev' || d.op === 'evl' || d.op === 'evx') { if (!RK) return { err: 'norank' }; const o = await RK.evAdm(d); if (o.ok && d.op !== 'evl') nudge(); return o; }
  if (d.op === 'del') { if (typeof d.id === 'string') await KV.hdel('fu:adm:msg', d.id); msgNew(); return { ok: 1 }; }
  return { err: 'bad' };
}
// ---------------- dárky k betě ----------------
// Kód a jeho odměna [vzhled z beden, kvalita]. Účet dostane každý dárek jednou, zápis je v hashi fu:gift:<účet>. Host nemá účet, u něj si to pamatuje jen jeho zařízení.
const CODES = { BETA1: [5, 2] };
const OG_END = Date.parse('2027-01-11T00:00:00+01:00'); // OG livery jde vyzvednout do 10. ledna 2027 včetně, pak ji dává jen správce
let giftOn = null, giftT = 0;
const giftSt = async () => { if (giftOn && Date.now() - giftT < 6e4) return giftOn; const o = parse((await KV.hgetall('fu:adm:gift')).on); giftT = Date.now(); return giftOn = { og: o.og === 0 ? 0 : 1, code: o.code === 0 ? 0 : 1 }; };
async function gift(d, ip) {
  const st = await giftSt(), on = { og: st.og && Date.now() < OG_END ? 1 : 0, code: st.code }; if (d.op === 'state') return { on };
  if (d.op !== 'og' && d.op !== 'code') return { err: 'bad' };
  if (rate('gift|' + ip, 20, 60e3)) return { err: 'rate' };
  if (!on[d.op]) return { err: 'off' };
  const k = d.op === 'og' ? 'og' : (typeof d.c === 'string' ? d.c : '').trim().toUpperCase().slice(0, 20);
  if (d.op === 'code' && !Object.prototype.hasOwnProperty.call(CODES, k)) return { err: 'bad' };
  let u = null; if (d.tok) { u = await who(d.tok); if (!u) return { err: 'auth' }; }
  if (u) { // OG je jen jedna značka, opakování nevadí. Kód jde do 2 minut zopakovat, kdyby se odpověď cestou ztratila.
    const t = +(await KV.hgetall('fu:gift:' + u))[k] || 0; if (t && k !== 'og' && Date.now() - t > 12e4) return { err: 'used' };
    if (!t) await KV.hset('fu:gift:' + u, k, String(Date.now()));
  }
  return k === 'og' ? { ok: 1 } : { ok: 1, k, g: CODES[k] };
}
// ---------------- nápis Správce u jména ----------------
// Značku adm do údajů v místnosti přidává jen server, a to spojení, které správce potvrdil svým účtem. Hráč si ji sám nastavit nemůže.
const admP = new Map(); // id spojení -> {k, t}
const isAdmP_ = (id, key) => { const a = admP.get(id); return !!a && a.k === key; };
// Které spojení patří kterému účtu ví jen server; z toho plyne nápis správce, štítek i právo na jméno.
const isAdmP = (id, key) => isAdmP_(id, key) && admP.get(id).u === ADMIN && !!ADMIN;
const accP = (id, key) => (isAdmP_(id, key) ? admP.get(id).u : '');
const labels = (id, key) => { const u = accP(id, key), t = u && tagC.get(u); return Object.assign({}, u && u === ADMIN ? { adm: 1 } : {}, t ? { tag: t } : {}, u && picC.has(u) ? { pi: picC.get(u) } : {}); };
const badge = id => { for (const r of rooms.values()) { const p = r.peers.get(id); if (!p) continue; const l = labels(id, p.key); if (p.presence.adm === l.adm && p.presence.tag === l.tag && p.presence.pi === l.pi) continue; const q = Object.assign({}, p.presence); delete q.adm; delete q.tag; delete q.pi; p.presence = Object.assign(q, l); p.v++; if (p.chg) { p.chg.add('adm'); p.chg.add('tag'); p.chg.add('pi'); } broadcast(r); } };
const ident = (u, d) => { const id = clean(d.id), k = keyOf(d.k); if (!id || !k) return 0; const a = admP.get(id); if (a && a.k === k && a.u === u) return 1; if (a && a.k !== k) return 0; if (admP.size > 3000) admP.delete(admP.keys().next().value); admP.set(id, { k, u }); badge(id); return 1; };
// ---------------- profilové obrázky ----------------
// fu:pic {účet: 'r7' hotový obrázek | 'u<otisk>' schválený vlastní}, fu:pici:<otisk> = JPEG v base64, fu:picw {účet: {d, t} čeká na správce | {no, t} zamítnutý}
// Cizí obrázek uvidí ostatní až po schválení. Server pustí jen malý JPEG bez údajů o fotce (Exif, poloha), hra ho posílá už překreslený.
const picC = new Map(), picD = new Map(); let picOk = null; const PICR = 16;
const picLoad = () => picOk = picOk || KV.hgetall('fu:pic').then(a => { for (const u in a) if (/^(r\d{1,2}|u[0-9a-f]{16})$/.test(a[u])) picC.set(u, a[u]); }).catch(() => { picOk = null; });
function picGood(d) {
  if (typeof d !== 'string' || d.length < 200 || d.length > 28000 || !/^[A-Za-z0-9+/]+={0,2}$/.test(d)) return false;
  const b = Buffer.from(d, 'base64'); if (b[0] !== 0xFF || b[1] !== 0xD8 || b[b.length - 2] !== 0xFF || b[b.length - 1] !== 0xD9) return false;
  let i = 2, dim = 0; while (i + 4 < b.length) {
    if (b[i] !== 0xFF) return false; const m = b[i + 1], l = b.readUInt16BE(i + 2); if (l < 2) return false;
    if (m === 0xDA) return !!dim; // od tady jsou jen obrazová data
    if (m >= 0xE1 && m <= 0xEF || m === 0xFE) return false; // Exif, profily, poznámky
    if (m >= 0xC0 && m <= 0xC2) { if (i + 9 > b.length || b.readUInt16BE(i + 5) !== 128 || b.readUInt16BE(i + 7) !== 128) return false; dim = 1; }
    i += 2 + l;
  } return false;
}
const picTell = u => { for (const [id, a] of admP) if (a.u === u) badge(id); };
const picPut = async (u, v) => { const o = picC.get(u); if (v) { picC.set(u, v); await KV.hset('fu:pic', u, v); } else { picC.delete(u); await KV.hdel('fu:pic', u); } if (o && o !== v && o[0] === 'u') { picD.delete(o.slice(1)); await KV.del('fu:pici:' + o.slice(1)); } picTell(u); };
const picYes = async (u, d) => { const h = sha(u + '|' + d).slice(0, 16); await KV.set('fu:pici:' + h, d); picD.set(h, d); await picPut(u, 'u' + h); await KV.hdel('fu:picw', u); };
const picW = async () => { const a = await KV.hgetall('fu:picw'), o = {}; for (const u in a) o[u] = parse(a[u]); return o; };
async function picOp(d, ip) {
  await picLoad();
  if (d.op === 'get') { const o = {}; for (const h of (Array.isArray(d.h) ? d.h : []).slice(0, 24)) { if (typeof h !== 'string' || !/^[0-9a-f]{16}$/.test(h)) continue; let v = picD.get(h); if (!v) { v = await KV.get('fu:pici:' + h); if (v) { if (picD.size > 400) picD.clear(); picD.set(h, v); } } if (v) o[h] = v; } return { d: o }; }
  const u = await who(d.tok); if (!u) return { err: 'auth' };
  const st = async () => { const w = (await picW())[u] || {}; return { ok: 1, pi: picC.get(u) || '', w: w.d ? 1 : 0, no: w.no ? 1 : 0 }; };
  if (d.op === 'me') return st();
  if (rate('pic|' + u, 30, 600e3) || rate('pici|' + ip, 60, 600e3)) return { err: 'rate' };
  if (d.op === 'set') { const n = d.n; if (!Number.isInteger(n) || n < -1 || n >= PICR) return { err: 'bad' }; await KV.hdel('fu:picw', u); await picPut(u, n < 0 ? '' : 'r' + n); return st(); }
  if (d.op === 'up') {
    if (!picGood(d.d)) return { err: 'bad' }; if (rate('picu|' + u, 6, 3600e3)) return { err: 'rate' };
    if (ADMIN && u === ADMIN) { await picYes(u, d.d); return st(); }
    const w = await picW(); if (!(w[u] && w[u].d) && Object.values(w).filter(x => x.d).length >= 200) return { err: 'full' };
    await KV.hset('fu:picw', u, JSON.stringify({ d: d.d, t: Date.now() })); return st();
  }
  return { err: 'bad' };
}
// ---------------- štítky hráčů (třeba „Aura“): přiděluje je jen správce ----------------
const tagC = new Map(); let tagOk = null;
const tagLoad = () => tagOk = tagOk || KV.hgetall('fu:adm:tag').then(a => { for (const u in a) if (a[u]) tagC.set(u, String(a[u]).slice(0, 12)); }).catch(() => { tagOk = null; });
// ---------------- filtr urážlivých jmen (stejný kód je ve hře i na serveru) ----------------
const NMF = (() => {
  const raw = 'bmlnZ2VyLG5pZ2dhLG5pZ2VyLG5pZ2d1aCxuaWdncixmdWNrZXIsZnVja2luZyxmdWNreW91LGZ1Y2tvZixtb3RoZXJmdWNrLGt1cnZhLGt1cnZ5LGt1cnZvLGt1cnZpLGt1cndhLGt1cnZpYyxrb2tvdCxrb2t1dCxwaWNvdmluLHBpY3VzLHZ5cGljLHphcGljLHptcmQsbXJkayxtcmRhdCxtcmRhYyxtcmRlaixwb21yZCx2eW1yZCxqZWJhdCxqZWJhYyxqZWJudXQsamViYWwsdnlqZWIsemFqZWIscG9qZWIsb2plYixyb3pqZWIsamViZW0samViZXMsa3VuZGEsa3VuZG8sa3VuZGlja2EsY3VyYWssY3VyYWwsY3VyYWMsYnV6bmEsYnV6bm8sYnV6ZXJhbnQsYnV6aWssdGVwbG91cyxjaWdvcyxjaWdhbixjaWdvc2ksc21yYWRsYXZ5Y2lrYW4saG92bm8sc3JhY2thLHBvc3JhbixuYXNyYXQsdnlzcmF0LHByZGVsLGhvbmltYnJrbyxob25pY3ZvayxzdWthY2VrLHN1bGlueSxwaW5kb3VyLGtvemlja3ksZmFnZ290LGZhZ2dldCxmYWdpdCxuaWdlcnMscmV0YXJkLHdob3JlLHNsdXR0eSxiaXRjaCxwdXNzeSxkaWNraGVhZCxiaWdkaWNrLHN1Y2tteSxjb2Nrc3VjayxzdWNrZGljayxzdWNrY29jayxwZW5pcyx2YWdpbmEscG9ybmh1Yixwb3Juc3RhcixyYXBpc3QscmFwaW5nLHBlZG9maWwscGVkb3BoaWwscGFlZG9waGlsLHBhZWRvLGNoaWxkcG9ybixoaXRsZXIsaGl0bHIsaGVpbGhpdCxzaWVnaGVpbCxzaWVnaGFpbCxoaW1tbGVyLGdvZWJiZWxzLGdvYmVscyxuYWNpc3RhLG5hY2lzdGksbmF6aXN0LG5lb25hemksaG9sb2NhdXN0LGhvbG9rYXVzdCxhdXNjaHdpdHosb3N2ZXRpbSxnYXNjaGFtYmVyLHBseW5vdmFrb21vcmEsd2hpdGVwb3dlcixiaWxhc2lsYSxraWxseW91cnNlbGYsa2lsbHVyc2VsZix6YWJpanNlLHphYnNlYmUsd2V0YmFjayxzaGVtYWxlLGN1bXNob3QsZGlsZG8sYmxvd2pvYixoYW5kam9iLG1hc3R1cmIsb3JnYXNtLGVqYWN1bCxqYWNrb2ZmLGplcmtvZmYsYXNzaG9sZSxhcnNlaG9sZSxzaGl0aGVhZCxidWxsc2hpdCxjdW50LGFyc2NobG9jaCxodXJlbnNvaG4sZm90emUsd2ljaHNlcixzY2h3dWNodGVsLG1pc3NnZWJ1cnQsY2h1aixwaWVyZG9sLHBpemRhLHBpemRlYyxzcGllcmRhbCxza3Vyd3lzeW4sY3dlbCxibHlhZCxwaWRvcixwaWRhcixwdXRhaW4sZW5jdWzDqSxlbmN1bGUsbmlxdWV0YW1lcmUsZmlsc2RlcHV0ZSxoaWpvZGVwdXRhLGhpam9kZXAsbWllcmRhLHBlbmRlam8sbWFyaWNvbixrYWZmaXIsc2FuZG5pZ2csdG93ZWxoZWFkLHJhZ2hlYWRzLGtpbGxqZXdzLGtpbGxhbGxqLGdhc3RoZWpld3MsZGVhdGh0byxzbXJ0emlkLHppZGlkb3BseW51LHppZGl2ZW4sY2VybmFodWJhLG9ubHlmYW5zLHRlcm9yaXN0LGFsa2FpZGEsaXNsYW1pY3N0YXRlLGhlaWxwdXRpbizRhdGD0Lgs0YXRg9C1LGZ1a2luZyxmdWtlcizQv9C40LfQtCzQtdCx0LDRgizQtdCx0LDQvSzQsdC70Y/QtCzQv9C40LTQvtGALNC/0LjQtNCw0YB8bmlnZyxuZWdyLGZ1Y2ssZmNrLGN1bnQsc2hpdCxzbHV0LHBvcm4sbmVncm9zLGtva3R8bmlnLG5pZ3MsbmlnYSxuaWdyLG5lZ3IsbmVncmksbmVncmlrLG5lZ2VyLGtrayxmYWcsZmFncyxmdWssZnVjLGZ1cSxmYWsscGljYSxwaWNpLHBpY3UscGlja2EscGljZSxqZWIsamViZSxtcmQsbXJkeSxjdW0sY3VtcyxhbmFsLGFudXMsdGl0cyxib29icyx3YW5rLHdhbmtlcix0d2F0LHJhcGUscmFwZWQscmFwZXMsY29vbixzcGljLGNoaW5rLGdvb2sscGFraSxuYXppLG5hemlzLGt5cyxqaXp6LGNvY2ssY29ja3MscGVkbyxwdXRhLHB1dG8sc3VrYSxzdWtpbixrdXJ2LHNyYWMsc3JhY2ksaG9tbyxob21vcyx0ZXBsb3VzLHppZGFrLHppZGFjaSx6aWQsemlkaSxuZWdlcmVrLGtrdCxjbnQsbmdyLG5nZ2EsZmd0LGlzaXMsY2lnYW4sY2lnb3MsY2lrYW5pLHRyYW5ueSx3aG9yLGhvZSxwdXNzeSxidXppayxidXpvLGJ1em5hLHBvcm4sc2llZyxyZWljaCxnZXN0YXBvLGFkb2xmaCxhc3NlcywxNDg4LDg4aGgsaGg4OHx0aGVyYXBpc3QsdGVyYXBpc3QsbmlnZXJpYSxtb250ZW5lZ3IsbmVncmVhbnUsbmVncm9uaSxuZWdyZXRlLG5lZ3JpdCxuZWdyb24sc2N1bnRob3JwZSxzZWt1bmQsa2lub3NoaXRhLHlhbWFzaGl0YSxtb3Jpc2hpdGEsbWF0c3VzaGl0YSx0YWtlc2hpdGEsaXNoaXRhLHBlbmlzdG9uZSxwZW5pc3VsYSxuYXppbSxuYXppcixuYXppZixjb2NrcGl0LHNoaXRha2Usc2hpaXRha2UsZnVrdXNoaW1hLGZ1a3VkYSxmdWt1aSxmdWt1LHJldGFyZGFudCxrdXJ2YXR1cg==', dec = typeof Buffer !== 'undefined' ? Buffer.from(raw, 'base64').toString('utf8') : new TextDecoder().decode(Uint8Array.from(atob(raw), c => c.charCodeAt(0)));
  const [J, T, W, O] = dec.split('|').map(x => x.split(','));
  const CYR = { а: 'a', в: 'b', е: 'e', ё: 'e', к: 'k', м: 'm', н: 'h', о: 'o', р: 'p', с: 'c', т: 't', у: 'y', х: 'x', і: 'i', ї: 'i', ѕ: 's', ј: 'j', ԁ: 'd', ɡ: 'g', α: 'a', β: 'b', ε: 'e', ι: 'i', κ: 'k', ν: 'v', ο: 'o', ρ: 'p', τ: 't', υ: 'u', ı: 'i' };
  const LEET = { 0: 'o', 1: 'i', 2: 'z', 3: 'e', 4: 'a', 5: 's', 6: 'g', 7: 't', 8: 'b', 9: 'g', '@': 'a', $: 's', '€': 'e', '!': 'i', '|': 'i', '+': 't' };
  const base = s => String(s || '').normalize('NFKD').replace(/[\u0300-\u036f\u200b-\u200f\u2060\ufeff]/g, '').replace(/([a-z])([A-Z])/g, '$1 $2').toLowerCase().replace(/ł/g, 'l').replace(/đ/g, 'd').replace(/ø/g, 'o').replace(/ß/g, 'ss');
  // zdvojená písmena: „niiigger“ i „kokkot“ se srovnají, „gg“ zůstane odlišené od „g“
  const src = w => [...w.matchAll(/(.)\1*/gu)].map(m => m[1].replace(/[^\p{L}\p{N}]/u, '\\$&') + (m[0].length > 1 ? '{' + m[0].length + ',}' : '+')).join('');
  const one = (L, a, b) => new RegExp(a + '(?:' + L.map(src).join('|') + ')' + b, 'u'), jR = one(J, '', ''), t1 = one(T, '^', ''), t2 = one(T, '', '$'), wR = one(W, '^', '$'), tR = { test: x => t1.test(x) || t2.test(x) }, oR = new RegExp(O.join('|'), 'gu');
  const C = new Map();
  const test = s => {
    const b = base(s), V = new Set([b, b.replace(/[аbвеёкмнорстухіїѕјԁɡαβεικνορτυı]/gu, c => CYR[c] || c)]);
    for (const v of [...V]) { const l = v.replace(/[0-9@$€!|+]/g, c => LEET[c] || c); V.add(l); V.add(l.replace(/vv/g, 'w').replace(/ph/g, 'f')); V.add(v.replace(/1/g, 'l').replace(/[0-9@$€!|+]/g, c => LEET[c] || c)); V.add(v.replace(/\d+$|^\d+/g, '')); }
    for (const v0 of V) {
      const v = v0.replace(oR, ' '), tk = v.split(/[^\p{L}\p{N}]+/u).filter(Boolean), all = tk.join('');
      if (jR.test(all)) return true;
      if (tk.some(t => tR.test(t) || wR.test(t)) || wR.test(all) || (tk.length > 2 && tk.every(t => t.length < 3) && tR.test(all))) return true;
    }
    return false;
  };
  return s => { const k = String(s == null ? '' : s).slice(0, 80); if (k.length < 3) return false; let r = C.get(k); if (r == null) { if (C.size > 4000) C.clear(); C.set(k, r = test(k)); } return r; };
})();
const nmOk_ = (s, d) => NMF(s) ? d : s; // nevhodné jméno se nahradí
// ---------------- konec filtru jmen ----------------
// Jména v odpovědích a v místnostech: špatné jméno (i starší, uložené dřív) ostatní neuvidí.
const nmHide = x => { if (Array.isArray(x)) x.forEach(nmHide); else if (x && typeof x === 'object') for (const k in x) { const v = x[k]; if (typeof v === 'string') { if ((k === 'n' || k === 'fn' || k === 'hn' || k === 'mn' || k === 'nm') && NMF(v)) x[k] = k === 'n' && v.length < 4 ? 'JEZ' : k === 'fn' ? '' : 'Jezdec'; else if (k === 'c' && v.length === 3 && NMF(v)) x[k] = 'JEZ'; } else nmHide(v); } return x; };
const nmMe = m => { m = Object.assign({}, m); if (NMF(m.n)) m.n = 'JEZ'; if (NMF(m.fn)) m.fn = ''; if (NMF(m.t)) m.t = ''; return m; };
const RUDE = 'Tohle jméno není vhodné, vyber si jiné.';
// ---------------- jedinečná jména ----------------
// Stejné jméno se pozná bez ohledu na velikost písmen, diakritiku, mezery a znaménka. Mapa: zjednodušené jméno -> účet, kterému patří.
const nk = s => String(s || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/ł/g, 'l').replace(/đ/g, 'd').replace(/ø/g, 'o').replace(/ß/g, 'ss').replace(/[^\p{L}\p{N}]/gu, '');
const NODEF = new Set(['', 'jezdec', 'driver', 'hrac', 'player', 'host', 'guest', 'ty', 'you', 'hrac2', 'player2']);
const nmM = new Map(); let nmOk = null; const nmMine = u => [...nmM].filter(([k, v]) => v === u).map(([k]) => k);
const nmSetK = (k, u) => { nmM.set(k, u); return KV.hset('fu:names', k, u); };
const nmLoad = () => nmOk = nmOk || (async () => {
  const a = await KV.hgetall('fu:names'); for (const k in a) if (k !== '@v') nmM.set(k, a[k]); if (a['@v']) return;
  // první spuštění: jména dostanou současní hráči, při shodě ten, kdo má účet déle
  const L = []; for (const u of Object.keys(await KV.hgetall('fu:adm:st')).slice(0, 5000)) { const c = parse(await KV.get('fu:u:' + u)); if (!c.n) continue; let pn = ''; try { pn = parse(parse((await KV.hgetall('fu:p:' + u)).f67p).v).pn || ''; } catch (e) {} L.push({ u, c: +c.c || 0, pn: String(pn).trim().slice(0, 12) }); }
  L.sort((x, y) => (y.u === ADMIN) - (x.u === ADMIN) || x.c - y.c); for (const x of L) if (nk(x.u) && !nmM.has(nk(x.u))) await nmSetK(nk(x.u), x.u); for (const x of L) { const k = nk(x.pn); if (!NODEF.has(k) && !nmM.has(k)) await nmSetK(k, x.u); }
  await KV.hset('fu:names', '@v', '1');
})().catch(e => { nmOk = null; throw e; });
const nmOwner = async k => { await nmLoad(); if (nmM.has(k)) return nmM.get(k); return /^[a-z0-9]{3,16}$/.test(k) && k !== '@v' && (await KV.get('fu:u:' + k)) ? k : ''; };
const nmSug = async (n, u) => { const b = String(n).trim().slice(0, 9), o = []; for (let i = 0; i < 12 && o.length < 3; i++) { const x = b + (i < 2 ? i + 2 : 10 + Math.floor(Math.random() * 990)), w = await nmOwner(nk(x)); if (!w || w === u) o.push(x); } return o; };
async function nameOp(d, ip) { // hráč se ptá, jestli smí jméno používat; přihlášenému se zapíše
  if (rate('nm|' + ip, 60, 60e3)) return { err: 'rate' }; const u = d.tok ? await who(d.tok) : ''; if (d.tok && !u) return { err: 'auth' };
  const n = (typeof d.n === 'string' ? d.n : '').replace(/[<>"&]/g, '').trim().slice(0, 12), k = nk(n); if (!k) return { err: 'bad' }; if (NMF(n)) return { err: 'rude' };
  if (NODEF.has(k)) { const a = u ? String(parse(await KV.get('fu:u:' + u)).n || u).slice(0, 12) : ''; return a && !NMF(a) ? { ok: 1, def: 1, sug: [a] } : { ok: 1, def: 1 }; }
  let o = await nmOwner(k); if (o && o !== u) return { err: 'taken', sug: await nmSug(n, u) }; if (!u) return { ok: 1 };
  o = nmM.get(k); if (!o) { await nmSetK(k, u); } const lk = nk(u); for (const x of nmMine(u)) if (x !== k && x !== lk) { nmM.delete(x); await KV.hdel('fu:names', x); } return { ok: 1 };
}
// ---------------- nahlášené chyby: jdou správci do hry ----------------
const txt = (s, m) => (typeof s === 'string' ? s : '').replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, '').trim().slice(0, m);
async function bugOp(d, ip) {
  const t = txt(d.t, 1500); if (t.length < 3) return { err: 'bad' }; if (rate('bug|' + ip, 5, 600e3) || rate('bugs', 60, 3600e3)) return { err: 'rate' };
  const u = d.tok ? await who(d.tok) : '', n = u ? String(parse(await KV.get('fu:u:' + u)).n || u) : txt(d.n, 12), a = await KV.hgetall('fu:adm:bug'), L = Object.keys(a).map(id => [id, parse(a[id])]).sort((x, y) => (y[1].x || 0) - (x[1].x || 0) || x[1].ts - y[1].ts);
  for (const [id] of L.slice(0, Math.max(0, L.length - 199))) await KV.hdel('fu:adm:bug', id);
  await KV.hset('fu:adm:bug', 'b' + Date.now().toString(36) + crypto.randomBytes(3).toString('hex'), JSON.stringify({ t, d: txt(d.d, 2500), n: n || '', u: u || '', ts: Date.now() })); return { ok: 1 };
}
// ---------------- recenze hry: každý hráč má jednu, nová přepíše starou; čte je jen správce ----------------
async function revOp(d, ip) {
  const st = Math.floor(num(d.s, 5)), t = txt(d.t, 500); if (!(st >= 1)) return { err: 'bad' }; if (rate('rev|' + ip, 6, 600e3) || rate('revs', 120, 3600e3)) return { err: 'rate' };
  const u = d.tok ? await who(d.tok) : '', gid = typeof d.g === 'string' && /^[0-9a-z]{8,20}$/.test(d.g) ? d.g : ''; if (!u && !gid) return { err: 'bad' }; const k = u || '~' + gid;
  const a = await KV.hgetall('fu:adm:rev'), L = Object.keys(a); if (!a[k] && L.length >= 300) { const o = L.map(x => [x, +parse(a[x]).ts || 0]).sort((x, y) => x[1] - y[1]); for (const [x] of o.slice(0, L.length - 299)) await KV.hdel('fu:adm:rev', x); }
  await KV.hset('fu:adm:rev', k, JSON.stringify({ s: st, t, n: u ? (await accIn(u)).n : '', u: u || '', nat: /^[a-z]{2}$/.test(d.nat) ? d.nat : '', m: d.m ? 1 : 0, ts: Date.now() })); return { ok: 1 };
}
// ---------------- odpovědi hráčů na zprávy správce ----------------
// Odpovědět může jen přihlášený hráč na zprávu, kterou opravdu dostal. Čte je jen správce, ostatní hráči se k nim nedostanou.
const RPM = 500, RPU = 30; let rpC = null;
const rpLoad = async () => { if (!rpC) { const a = await KV.hgetall('fu:adm:rep'); if (!rpC) rpC = new Map(Object.keys(a).map(k => [k, Object.assign(parse(a[k]), { id: k })])); } return rpC; };
const rpDel = async id => { rpC.delete(id); await KV.hdel('fu:adm:rep', id); };
const rpAll = async () => [...(await rpLoad()).values()].sort((a, b) => a.ts - b.ts);
async function repOp(u, d) {
  if (ADMIN && u === ADMIN) return { err: 'bad' }; if ((await cbLoad()).has(u)) return { err: 'ban' };
  const mid = typeof d.m === 'string' ? d.m : ''; let q = ''; if (mid === 'mwelcome') { const w = await wel(); if (!w.on) return { err: 'bad' }; q = w.cs || w.en; } else { const m = (await msgs()).find(m => m.id === mid && (m.to === 'all' || (Array.isArray(m.to) && m.to.includes(u)))); if (!m) return { err: 'bad' }; q = m.t; }
  const t = chTxt(d.t, 200); if (!t) return { err: 'bad' }; if (rate('rep|' + u, 5, 600e3) || rate('repd|' + u, 30, 864e5) || rate('reps', 300, 3600e3)) return { err: 'rate' };
  const L = await rpAll(), my = L.filter(x => x.u === u); for (const x of my.slice(0, Math.max(0, my.length - RPU + 1))) await rpDel(x.id); if (rpC.size >= RPM) for (const x of L.filter(x => rpC.has(x.id)).slice(0, rpC.size - RPM + 1)) await rpDel(x.id);
  const id = 'r' + Date.now().toString(36) + crypto.randomBytes(3).toString('hex'), o = { u, n: await frN(u), t, m: mid, q: String(q).slice(0, 200), ts: Date.now() }; rpC.set(id, Object.assign({ id }, o)); await KV.hset('fu:adm:rep', id, JSON.stringify(o)); return { ok: 1 };
}
// ---------------- chat v místnosti online události ----------------
// Píše jen přihlášený hráč, který v místnosti opravdu je. Zprávy žijí jen v paměti místnosti, na disk jde pouze zpráva, kterou někdo nahlásí.
const CHM = 40; let cbC = new Set(), cbT = 0; const cbLoad = async () => { if (Date.now() - cbT > 6e4) { cbT = Date.now(); cbC = new Set(Object.keys(await KV.hgetall('fu:adm:cban'))); } return cbC; };
const chRoom = d => { const id = clean(d.id), k = keyOf(d.k); if (!id || !k) return null; for (const r of rooms.values()) { if (!r.nm.startsWith('r-') || /^r-(rk|wt)-/.test(r.nm)) continue; const p = r.peers.get(id); if (p && p.key === k) return r; } return null; };
function chTxt(s, max = 160) { // sprostá slova, odkazy, e-maily a telefonní čísla se nahradí tečkami
  s = txt(s, max).replace(/[\r\n\t]+/g, ' ').replace(/[\u200b-\u200f\u202a-\u202e\u2060-\u2069\ufeff]/g, '');
  s = s.replace(/\S+@\S+\.\S+/g, '•••').replace(/(https?:\/\/|www\.)\S*/gi, '•••').replace(/\b[\w-]+\.(com|cz|sk|net|org|gg|io|eu|de|pl|ru|me|tv|xyz|link|app|info)\b\S*/gi, '•••').replace(/\+?\d(?:[\s().\-]?\d){7,}/g, '•••');
  s = s.replace(/\S+/g, w => NMF(w) ? '•••' : w);
  const l = s.split(/[^\p{L}\p{N}]+/u).filter(Boolean); for (let i = 0; i < l.length; i++) { let j = i; while (j < l.length && l[j].length < 3) j++; if (j - i > 2 && NMF(l.slice(i, j).join(''))) return '•••'; if (j > i) i = j - 1; } // sprosté slovo po písmenkách
  return s.trim();
}
// Výhra v naplánovaném závodě chodí jako osobní zpráva s dárkem. Stejné číslo zprávy se jen přepíše, takže se nedá dostat dvakrát.
const prize = async (u, id, t, m) => { await KV.hset('fu:adm:msg', id, JSON.stringify({ t, to: [u], from: '', f: 'Formula Ultimate', g: { m, c: null, l: null, p: null }, ts: Date.now() })); msgNew(); nudge(); };
const chOut = (r, m) => { const t = 'data: ' + JSON.stringify({ ch: m }) + '\n\n'; for (const res of r.clients.values()) { try { if (res.writableLength < 48e3) res.write(t); } catch (e) {} } };
async function chatOp(u, d) {
  const r = chRoom(d); if (!r) return { err: 'room' };
  if (d.op === 'rep') {
    const m = (r.ch || []).find(m => m.i === d.i); if (!m || m.u === u) return { err: 'bad' }; m.rp = m.rp || new Set(); if (m.rp.has(u)) return { ok: 1 }; if (rate('chr|' + u, 8, 600e3)) return { err: 'rate' }; m.rp.add(u);
    const j = r.ch.indexOf(m), cx = r.ch.slice(Math.max(0, j - 6), j + 4).map(x => x.n + ': ' + x.t).join('\n');
    await KV.hset('fu:adm:bug', 'b' + Date.now().toString(36) + crypto.randomBytes(3).toString('hex'), JSON.stringify({ t: 'CHAT · ' + m.n + ': ' + m.t, d: cx, n: (await accIn(u)).n, u, cu: m.u, ts: Date.now() })); return { ok: 1 };
  }
  if ((await cbLoad()).has(u)) return { err: 'ban' };
  if (rate('ch|' + u, 5, 10e3) || rate('chm|' + u, 20, 60e3)) return { err: 'rate' };
  const t = chTxt(d.t); if (!t) return { err: 'bad' }; const L = r.ch = r.ch || []; if (L.length && L[L.length - 1].u === u && L[L.length - 1].t === t) return { err: 'rate' };
  const a = await accIn(u), m = { i: Date.now().toString(36) + crypto.randomBytes(3).toString('hex'), u, n: NMF(a.n) ? 'Jezdec' : a.n, t, ts: Date.now() }; L.push(m); while (L.length > CHM) L.shift(); chOut(r, [m]); return { ok: 1 };
}
// ---------------- postup hráče: zápis ze starého stavu se odmítne, server si drží zálohy ----------------
const pgL = new Map(), pgLock = (u, fn) => { const p = (pgL.get(u) || Promise.resolve()).catch(() => {}).then(fn); pgL.set(u, p); p.catch(() => {}).then(() => { if (pgL.get(u) === p) pgL.delete(u); }); return p; };
const pgSum = v => { const o = parse(v), st = obj(o.st), ca = obj(o.ca); let p = Object.keys(obj(o.eq)).length; for (const k in obj(o.pt)) p += Math.floor(num(o.pt[k], 9999)); return { r: num(st.races) + num(st.onl), p, s: num(ca.season), d: num(ca.rd), a: Object.keys(obj(o.ac)).length, m: num(o.money, 1e12) }; };
const PBN = 12;
async function pgBack(u, o, w) { const a = await KV.hgetall('fu:pb:' + u), f = Object.keys(a).sort((x, y) => parseInt(x) - parseInt(y)); // staré zálohy odcházejí první, ty před ztrátou až nakonec
  await KV.hset('fu:pb:' + u, Date.now() + (w ? 'w' : 'd'), JSON.stringify({ v: o.v })); while (f.length >= PBN) { const i = f.findIndex(x => !x.endsWith('w')); await KV.hdel('fu:pb:' + u, f.splice(i < 0 ? 0 : i, 1)[0]); } }
const pgLast = new Map();
const saveProg = (u, v, t, bt) => pgLock(u, async () => {
  const o = parse((await KV.hgetall('fu:p:' + u)).f67c), has = typeof o.v === 'string';
  if (has && typeof bt === 'number' && bt !== o.t && o.v !== v) return { cf: { v: o.v, t: o.t, ...(o.rs ? { rs: 1 } : {}) } };
  if (has && o.v !== v) { const a = pgSum(o.v), b = pgSum(v), w = b.r < a.r || b.p < a.p - 6 || b.a < a.a || b.s < a.s || (b.s === a.s && b.d < a.d);
    if (w && typeof bt !== 'number') return { err: 'old' }; // starší verze hry nesmí postup zmenšit
    if (!pgLast.has(u)) { if (pgLast.size > 5000) pgLast.clear(); pgLast.set(u, Math.max(0, ...Object.keys(await KV.hgetall('fu:pb:' + u)).map(x => parseInt(x) || 0))); }
    if (w || Date.now() - pgLast.get(u) > 6 * 36e5) { try { await pgBack(u, o, w); pgLast.set(u, Date.now()); } catch (e) { console.error('záloha:', e.message); if (w) return { err: 'db' }; } } }
  if (has && t <= o.t) t = o.t + 1;
  await KV.hset('fu:p:' + u, 'f67c', JSON.stringify({ v, t })); return { ok: 1, t }; });
// ---------------- garáž hráče (peníze, vylepšení, díly, livery) z uloženého postupu; vidí ji přátelé a správce ----------------
async function garage(x, rl) {
  const v = parse(parse((await KV.hgetall('fu:p:' + x)).f67c).v), lv = obj(v.lv), cnt = (o, re) => { const r = {}; for (const k of Object.keys(obj(o)).slice(0, 300)) if (re.test(k) && +o[k] > 0) r[k] = Math.floor(num(o[k], 9999)); return r; };
  if (v.money === undefined) return null; const lc = cnt(v.lc, /^(\d{1,2}_[0-4]|og|r[0-5])$/), eq = {}; for (const k of Object.keys(obj(v.eq))) if (/^[0-8]$/.test(k) && Number.isInteger(v.eq[k]) && v.eq[k] >= 0 && v.eq[k] < 5) eq[k] = v.eq[k];
  await glLoad().catch(() => {}); const r = [0, 1, 2, 3, 4, 5].filter(i => (rl || []).includes('liv' + i) || gifted(x, i));
  return { mo: num(v.money, 1e12), up: Object.fromEntries(['e', 'a', 't', 'b'].map(k => [k, Math.floor(num(obj(v.up)[k], 5))])), eq, pt: cnt(v.pt, /^[0-8]_[0-4]$/), lc, xm: obj(v.xl).v26 ? 1 : 0, rl: r, pat: Math.floor(num(lv.pat, 99)), tq: Math.floor(num(lv.tq, 4)), ad: ADMIN && x === ADMIN ? 1 : 0 };
}
// ---------------- profil kamaráda: herní výsledky a garáž, žádné zprávy ----------------
async function profile(x) {
  const o = parse((await KV.hgetall('fu:adm:st'))[x]), p = frP.get(x), on = !!p && Date.now() - p.t < 40e3, r = { n: await frN(x), nat: o.nat || '', c: o.c || '', dev: o.dev || '', s: on ? Date.now() : o.s || 0, on: on ? 1 : 0, i: on ? p.i : -1, w: on ? p.w : '', bt: obj(o.bt), tr: obj(o.tr) };
  for (const k of ['la', 'cr', 'on', 'mi', 'km', 'ra', 'wi', 'po', 'ti', 'ac']) r[k] = num(o[k]); let rw = []; if (RK) { try { const j = await RK.api('rkme', { n: x }, 'profil'); if (j && j.p) rw = j.p.rw || []; if (j && j.p) r.rk = { r: num(j.p.r), g: num(j.p.g), w: num(j.p.w), rank: num(j.rank) }; } catch (e) {} } r.gr = await garage(x, rw); return Object.assign(r, x === ADMIN && ADMIN ? { adm: 1 } : {}, tagC.has(x) ? { tag: tagC.get(x) } : {}, picC.has(x) ? { pi: picC.get(x) } : {});
}
// ---------------- sledování hráče správcem ----------------
// Správce dostane náhodný kód místnosti, hráč ho najde ve svých zprávách. Kód platí jen, dokud se správce dívá.
const spies = new Map(); // účet hráče -> {c, t}
const spyOf = u => { const s = spies.get(u); if (!s) return null; if (Date.now() - s.t > 45e3) { spies.delete(u); return null; } return s.c; };
const spyRoom = name => { for (const u of [...spies.keys()]) if ('r-' + spyOf(u) === name) return true; return false; };
// ---------------- přátelé ----------------
// fu:fr:<účet> = {účet druhého: {s, t, n}}; s: f přítel, in přišlá žádost, out odeslaná, no odmítnutá (dál už neruší)
const frC = new Map(), frP = new Map(), frI = new Map(); // seznamy v paměti, kdo je online, pozvánky
const frGet = async u => { let o = frC.get(u); if (o) return o; const a = await KV.hgetall('fu:fr:' + u); o = frC.get(u); if (o) return o; o = new Map(); for (const k in a) { const v = parse(a[k]); if (v.s) o.set(k, v); } if (frC.size > 3000) frC.clear(); frC.set(u, o); return o; };
const frSet = async (u, x, s, n) => { const o = await frGet(u); if (!s) { if (o.delete(x)) await KV.hdel('fu:fr:' + u, x); return; } const v = { s, t: Date.now(), n }; o.set(x, v); await KV.hset('fu:fr:' + u, x, JSON.stringify(v)); };
const frN = async u => { const n = String(parse(await KV.get('fu:u:' + u)).n || u); return NMF(n) ? 'Jezdec' : n; };
const frInv = u => (frI.get(u) || []).filter(i => Date.now() - i.t < 5 * 60e3);
const frCnt = async u => { let n = 0; for (const v of (await frGet(u)).values()) if (v.s === 'in') n++; return n; };
async function friends(u, d) {
  const o = await frGet(u);
  if (d.op === 'list') { const now = Date.now(), l = []; for (const [id, v] of o) { if (v.s === 'no') continue; const p = v.s === 'f' && frP.get(id), on = !!p && now - p.t < 40e3; l.push({ id, n: v.n || id, s: v.s, on: on ? 1 : 0, i: on ? p.i : -1, w: on ? p.w : '', ...(ADMIN && id === ADMIN ? { adm: 1 } : {}), ...(v.s === 'f' && tagC.has(id) ? { tag: tagC.get(id) } : {}), ...(v.s === 'f' && picC.has(id) ? { pi: picC.get(id) } : {}) }); } return { l, inv: frInv(u) }; }
  if (rate('fr|' + u, 60, 60e3)) return { err: 'rate' };
  if (d.op === 'add') {
    const x = (typeof d.n === 'string' ? d.n : '').trim().toLowerCase(); if (!UNAME.test(x)) return { err: 'nouser' }; if (x === u) return { err: 'self' };
    if (rate('fra|' + u, 20, 3600e3)) return { err: 'rate' };
    const m = o.get(x); if (m && m.s === 'f') return { err: 'already' };
    const raw = await KV.get('fu:u:' + x); if (!raw) return { err: 'nouser' }; const n = String(parse(raw).n || x), q = await frGet(x), h = q.get(u), me = await frN(u);
    if (m && m.s === 'in' || h && h.s === 'out') { await frSet(u, x, 'f', n); await frSet(x, u, 'f', me); return { ok: 1, f: 1, n }; }
    let a = 0, b = 0; for (const v of o.values()) if (v.s !== 'no' && v.s !== 'in') a++; for (const v of q.values()) if (v.s === 'in') b++; if (a >= 100 || b >= 50) return { err: 'full' };
    await frSet(u, x, 'out', n); if (!h) await frSet(x, u, 'in', me); return { ok: 1, n };
  }
  const x = typeof d.id === 'string' ? d.id : '', m = o.get(x); if (!m) return { err: 'bad' };
  if (d.op === 'prof') return m.s === 'f' ? { p: await profile(x) } : { err: 'bad' };
  if (d.op === 'yes') { if (m.s !== 'in') return { err: 'bad' }; await frSet(u, x, 'f', m.n); await frSet(x, u, 'f', await frN(u)); return { ok: 1 }; }
  if (d.op === 'no') { if (m.s !== 'in') return { err: 'bad' }; await frSet(u, x, 'no', m.n); return { ok: 1 }; }
  if (d.op === 'del') { if (m.s !== 'f' && m.s !== 'out') return { err: 'bad' }; await frSet(u, x, null); const h = (await frGet(x)).get(u); if (h && h.s !== 'no') await frSet(x, u, null); return { ok: 1 }; }
  if (d.op === 'inv') {
    const c = String(d.c || ''), k = String(d.r || ''); if (m.s !== 'f' || !/^fu-[a-z0-9]{3,12}$/.test(c) || !/^fu-[a-z0-9-]{3,33}$/.test(k)) return { err: 'bad' };
    frI.set(x, [{ f: u, n: await frN(u), c, r: k, t: Date.now() }, ...frInv(x).filter(i => i.f !== u)].slice(0, 5)); return { ok: 1 };
  }
  return { err: 'bad' };
}
const lbRate = new Map();
function lbRows(all, m) { const min = MINT[m] || 15, r = []; for (const id in all) { try { const o = JSON.parse(all[id]); if (o && o.t > min) r.push({ id, n: o.n, c: o.c, nat: o.nat, t: o.t }); } catch (e) {} } return r.sort((a, b) => a.t - b.t); }
async function api(name, d, ip) { const o = await api_(name, d, ip); return name === 'adm' || name === 'load' || name === 'webstat' ? o : nmHide(o); }
async function api_(name, d, ip) {
  if (name === 'rkq' ? rate('rkq|' + ip, 600, 60e3) : rate('api|' + ip, 240, 60e3)) return { err: 'Příliš mnoho požadavků, zkus to za chvíli.' };
  if (name === 'web') return WS ? WS.count(d, ip) : { err: 'unknown' }; // anonymní počítadlo webu
  if (/^rk[a-z]+$/.test(name)) return RK ? RK.api(name, d, ip) : { err: 'norank' };
  if (name === 'gift') return gift(d, ip);
  if (name === 'ping') return { ok: 1 };
  if (name === 'bug') return bugOp(d, ip);
  if (name === 'rev') return revOp(d, ip);
  if (name === 'name') return nameOp(d, ip);
  if (name === 'pic') return picOp(d, ip);
  // host bez účtu: jen zprávy pro všechny, bez dárků
  if (name === 'inbox' && !d.tok) return { ...(RK ? RK.evNext() : {}), l: (await msgs()).filter(m => Date.now() - m.ts < 3 * 864e5 && m.to === 'all').slice(0, 5).map(m => ({ id: m.id, t: m.t, f: m.f || '', g: {}, ts: m.ts })) };
  if (name === 'register' || name === 'login') {
    if (limited(ip)) return { err: 'Příliš mnoho pokusů, zkus to za pár minut.' };
    const u = (typeof d.u === 'string' ? d.u : '').trim(), p = typeof d.p === 'string' ? d.p : '';
    if (!UNAME.test(u)) return { err: 'Jméno musí mít 3–16 znaků (písmena bez diakritiky, čísla, _ . -).' };
    if (p.length > 64 || p.length < (name === 'register' ? 8 : 6)) return { err: name === 'register' ? 'Heslo musí mít 8 až 64 znaků.' : 'Špatné jméno nebo heslo.' };
    if (name === 'register' && p.toLowerCase().includes(u.toLowerCase())) return { err: 'Heslo nesmí obsahovat tvoje jméno.' };
    const key = 'fu:u:' + u.toLowerCase();
    const uk = '@' + u.toLowerCase(); if (name === 'login' && limited(uk)) return { err: 'Příliš mnoho pokusů, zkus to za pár minut.' };
    if (name === 'register') {
      if (NMF(u)) return { err: RUDE, rude: 1 };
      if (ADMIN && u.toLowerCase() === ADMIN) return { err: 'Tohle jméno je vyhrazené pro správce hry.' };
      if (rate('reg|' + ip, 6, 3600e3)) return { err: 'Z tohoto připojení vzniklo moc účtů, zkus to za hodinu.' };
      { const o = await nmOwner(nk(u)); if (o && o !== u.toLowerCase()) return { err: 'Tohle jméno už někdo má.' }; }
      const salt = crypto.randomBytes(16).toString('hex'), hash = (await scryptP(p, salt)).toString('hex');
      if (!(await KV.setnx(key, JSON.stringify({ n: u, salt, hash, c: Date.now() })))) return { err: 'Tohle jméno už někdo má.' };
      if (nk(u) && !nmM.has(nk(u))) await nmSetK(nk(u), u.toLowerCase());
      return { tok: await newToken(u.toLowerCase()), u };
    }
    const raw = await KV.get(key); let acc = null; try { acc = raw && JSON.parse(raw); } catch (e) {}
    if (!acc) { await scryptP(p, 'neexistuje'); failed(ip); failed(uk); return { err: 'Špatné jméno nebo heslo.' }; }
    const h = await scryptP(p, acc.salt), want = Buffer.from(acc.hash, 'hex');
    if (want.length !== h.length || !crypto.timingSafeEqual(h, want)) { failed(ip); failed(uk); return { err: 'Špatné jméno nebo heslo.' }; }
    fails.delete(uk);
    return { tok: await newToken(u.toLowerCase()), u: acc.n };
  }
  if (name === 'lbget' || name === 'lbsub') {
    const m = Math.floor(+d.map); if (!(m >= 0 && m < 100)) return { err: 'bad' };
    const key = 'fu:lb3:' + m;
    if (name === 'lbsub') {
      const t = +d.t; if (!(t > (MINT[m] || 15) && t < 900)) return { err: 'bad' };
      const lr = lbRate.get(ip) || 0; if (Date.now() - lr < 800) return { err: 'rate' }; lbRate.set(ip, Date.now());
      const acc = await who(d.tok); if (!acc) return { err: 'auth' }; const id = 'u:' + acc;
      let n = String(d.n || 'Jezdec').replace(/[<>"&]/g, '').trim().slice(0, 12) || 'Jezdec', c = String(d.c || '').replace(/[^A-Za-zÁ-ž0-9]/g, '').slice(0, 3).toUpperCase(), nat = /^[a-z]{2}$/.test(d.nat) ? d.nat : '';
      if (NMF(n)) n = (await frN(acc)).slice(0, 12); if (NMF(c)) c = nk(n).slice(0, 3).toUpperCase();
      { const o = await nmOwner(nk(n)); if (o && o !== acc) n = (await frN(acc)).slice(0, 12); }
      const all = await KV.hgetall(key); let old = null; try { old = all[id] && JSON.parse(all[id]); } catch (e) {}
      if (!old || t < old.t || old.n !== n || old.c !== c || old.nat !== nat) await KV.hset(key, id, JSON.stringify({ n, c, nat, t: old && old.t < t ? old.t : +t.toFixed(3), ts: Date.now() }));
      all[id] = JSON.stringify({ n, c, t: old && old.t < t ? old.t : t });
      const rows = lbRows(all, m); return { ok: 1, rank: rows.findIndex(r => r.id === id) + 1, best: old && old.t < t ? old.t : t };
    }
    const acc = await who(d.tok), myId = acc ? 'u:' + acc : ''; const rows = lbRows(await KV.hgetall(key), m), mi = rows.findIndex(r => r.id === myId); return { rows: rows.slice(0, 50).map(r => ({ n: r.n, c: r.c, nat: r.nat || '', t: r.t, me: r.id === myId ? 1 : 0, ...(ADMIN && r.id === 'u:' + ADMIN ? { adm: 1 } : {}), ...(tagC.has(r.id.slice(2)) ? { tag: tagC.get(r.id.slice(2)) } : {}), ...(picC.has(r.id.slice(2)) ? { pi: picC.get(r.id.slice(2)) } : {}) })), total: rows.length, rank: mi + 1, mine: mi >= 0 ? rows[mi].t : 0 };
  }
  const u = await who(d.tok); if (!u) return { err: 'auth' };
  if (name === 'load') { const raw = await KV.get('fu:u:' + u); let n = u; try { n = JSON.parse(raw).n; } catch (e) {} const h = await KV.hgetall('fu:p:' + u), data = {}; for (const k in h) { try { data[k] = JSON.parse(h[k]); } catch (e) {} } return { u: n, data }; }
  if (name === 'save') {
    const k = typeof d.k === 'string' ? d.k : '', v = d.v, t = Math.min(Date.now() + 6e4, +d.t || Date.now());
    if (!PKEY.test(k) || typeof v !== 'string' || v.length > 400000) return { err: 'bad' };
    if (rate('save|' + u, 60, 60e3)) return { err: 'rate' };
    if (k === 'f67c') return saveProg(u, v, t, d.bt);
    await KV.hset('fu:p:' + u, k, JSON.stringify({ v, t })); return { ok: 1 };
  }
  if (name === 'stget') return { o: parse((await KV.hgetall('fu:adm:st'))[u]) };
  if (name === 'stput') { if (rate('st|' + u, 30, 60e3)) return { err: 'rate' }; const n = parse(await KV.get('fu:u:' + u)).n || u; await KV.hset('fu:adm:st', u, JSON.stringify(statOf(d.o, n))); return Object.assign({ ok: 1 }, Date.now() - admW < 20e3 ? { w: 1 } : {}, spyOf(u) ? { sp: spyOf(u) } : {}); }
  if (name === 'inbox') { await tagLoad(); const me = await seen(u), W = await wel(), wm = W.on && me.c > W.ts && Date.now() - me.c < 7 * 864e5 && u !== ADMIN ? [{ id: 'mwelcome', t: W.cs || W.en, te: W.en || W.cs, f: W.f, g: {}, ts: me.c }] : []; if (d.id) ident(u, d); // hráč dostane jen zprávy pro všechny a pro sebe, bez seznamu ostatních příjemců
    const l = (await msgs()).filter(m => Date.now() - m.ts < 30 * 864e5 && ((m.to === 'all' && m.from !== u) || (Array.isArray(m.to) && m.to.includes(u)))).slice(0, 20).map(m => ({ id: m.id, t: m.t, f: m.f || '', g: m.g, ts: m.ts, ...(m.to !== 'all' ? { p: 1 } : {}) })); const w = Date.now() - admW < 20e3 ? { w: 1 } : {}, z = obj(d.z); if (frP.size > 5000) frP.clear(); frP.set(u, { t: Date.now(), i: Number.isInteger(z.i) && z.i >= 0 && z.i < 100 ? z.i : -1, w: /^[a-z]$/.test(z.w) ? z.w : 'm' }); return Object.assign(RK ? RK.evNext() : {}, { l: [...l, ...wm], me: u, fr: await frCnt(u), inv: frInv(u) }, w, spyOf(u) ? { sp: spyOf(u) } : {}, ADMIN && u === ADMIN ? { adm: 1, arr: arrL.filter(a => Date.now() - a.t < 3e5), rp: (await rpAll()).filter(x => !x.x).slice(-20).map(x => ({ id: x.id, u: x.u, n: x.n, t: x.t, ts: x.ts })) } : {}, tagC.has(u) ? { tag: tagC.get(u) } : {}, picC.has(u) ? { pi: picC.get(u) } : {});
  }
  if (name === 'fr') return friends(u, d);
  if (name === 'chat') return chatOp(u, d);
  if (name === 'rep') return repOp(u, d);
  if (name === 'webstat') return !ADMIN || u !== ADMIN ? { err: 'forbidden' } : WS ? WS.get() : { err: 'unknown' };
  if (name === 'adm') return admin(u, d);
  if (name === 'logout') { frP.delete(u); await KV.del('fu:t:' + sha(d.tok)); whoC.delete('fu:t:' + sha(d.tok)); return { ok: 1 }; }
  return { err: 'unknown' };
}

// ---------------- ranked (hledání soupeřů, rating, sezóny) ----------------
let RK = null;
try { RK = require('./ranked.js')({ KV, who, rooms, room, broadcast, drop, keyOf, rate, gifted, prize, adm: u => !!ADMIN && String(u || '').toLowerCase() === ADMIN, pi: u => picC.get(u) || '', hide: n => (NMF(n) ? 'Jezdec' : n), persist: !!UP_URL || !process.env.RENDER }); } catch (e) { console.error('ranked se nespustil:', e.message); }
glLoad().catch(() => {});

// ---------------- statistiky webu (počty návštěv, spuštění bety a stažení) ----------------
let WS = null;
try { WS = require('./webstat.js')({ KV, redis: UP_URL ? redis : null, rate }); } catch (e) { console.error('statistiky webu se nespustily:', e.message); }
if (WS) process.once('SIGTERM', () => { const end = () => process.exit(0); setTimeout(end, 5e3); WS.flush().then(end, end); }); // Render server uspává a restartuje, počty se před tím uloží

const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.png': 'image/png', '.json': 'application/json', '.webmanifest': 'application/manifest+json', '.txt': 'text/plain; charset=utf-8', '.mp4': 'video/mp4' };
// Ven se dávají jen soubory hry, nic jiného ze složky serveru.
const PUB = /^\/(index\.html|sw\.js|manifest\.webmanifest|manifest\.json|favicon\.ico|[\w\-]+\.png|menu[123]\.mp4|icons\/[\w\-]+\.png)$/;
tagLoad(); picLoad(); nmLoad().catch(e => console.error('jména', e.message));
const server = http.createServer((req, res) => {
  try { handle(req, res); } catch (e) { console.error('požadavek', e.message); try { res.writeHead(400); res.end(); } catch (x) {} }
});
function body(req, res, max, done) {
  const c = []; let n = 0, over = 0;
  req.on('data', x => { n += x.length; if (n > max) { if (!over) { over = 1; try { res.writeHead(413); res.end(); } catch (e) {} req.destroy(); } } else c.push(x); });
  req.on('error', () => {});
  req.on('end', () => { if (over) return; let d; try { d = JSON.parse(Buffer.concat(c).toString('utf8') || '{}'); } catch (e) { d = null; } if (!d || typeof d !== 'object' || Array.isArray(d)) { res.writeHead(400); res.end(); return; } Promise.resolve().then(() => done(d)).catch(e => { console.error('požadavek', e.message); try { res.writeHead(500); res.end(); } catch (x) {} }); });
}
// Vstup do místnosti: kontroly společné pro EventSource (/ev) i WebSocket (/ws)
function admit(u, ip) {
  const name = clean(u.searchParams.get('room')), id = clean(u.searchParams.get('id')), key = keyOf(u.searchParams.get('k'));
  if (!name || !id) return { code: 400 };
  if (/^r-rk-/.test(name) && !(RK && RK.gate(name, id, key))) return { code: 403 }; // do ranked závodu smí jen vylosovaní hráči
  if (/^r-wt-/.test(name) && !spyRoom(name)) return { code: 403 }; // sledování: jen platný kód od správce
  if ((conns.get(ip) || 0) >= MAXCONN) return { code: 429 };
  const r = room(name); if (!r) return { code: 503 };
  const was = r.peers.get(id); if (was && was.key !== key) return { code: 403 };
  if (!was && r.peers.size >= (name === '@lobby' ? 200 : /^r-wt-/.test(name) ? 2 : MAXP)) return { code: 429 };
  return { name, id, key, r };
}
function join(a, res, d, ip) {
  const { name, id, key, r } = a; conns.set(ip, (conns.get(ip) || 0) + 1);
  const old = r.clients.get(id); if (old) { try { old.end(4001); } catch (e) {} }
  res.fuD = d; r.clients.set(id, res);
  if (!r.peers.has(id)) r.peers.set(id, { presence: labels(id, key), v: 0, t: Date.now(), key, chg: new Set(Object.keys(labels(id, key))) });
  res.write(snapshot(r)); if (r.ch && r.ch.length) res.write('data: ' + JSON.stringify({ ch: r.ch.map(m => ({ i: m.i, u: m.u, n: m.n, t: m.t, ts: m.ts })) }) + '\n\n'); broadcast(r);
  let done = 0; return () => { if (done) return; done = 1; const n = (conns.get(ip) || 1) - 1; if (n > 0) conns.set(ip, n); else conns.delete(ip); if (r.clients.get(id) === res) drop(name, id); };
}
// Zápis údajů hráče, vrací stavový kód
function put(name, id, key, d) {
  if (!name || !id) return 400;
  const r = rooms.get(name), p = r && r.peers.get(id);
  if (p && p.key !== key) return 403;
  if (d.leave) { if (p) { if (r.rk && RK) RK.left(name, id); drop(name, id); } return 200; }
  if (!p) return 409; // zapisovat smí jen připojený hráč
  if (rate('p|' + name + '|' + id, 400, 5e3)) return 429;
  const raw = d.patch && typeof d.patch === 'object' && !Array.isArray(d.patch) ? d.patch : {}, patch = r.rk && RK ? RK.patch(name, id, raw) : raw, next = Object.assign({}, p.presence);
  if (patch.me && typeof patch.me === 'object' && patch.me.fn) { const o = nmM.get(nk(patch.me.fn)); if (typeof patch.me.fn !== 'string' || o && o !== accP(id, key)) patch.me = Object.assign({}, patch.me, { fn: '' }); }
  if (patch.me && typeof patch.me === 'object') patch.me = nmMe(patch.me); for (const k of ['hub', 'ev', 'rv']) if (patch[k] && typeof patch[k] === 'object') nmHide(patch[k]);
  if (r.rk && raw.car === null) delete next.car;
  let big = 0; for (const k of Object.keys(patch)) { if (!PRK.has(k)) continue; if (k !== 'car' && k !== 'hit' && k !== 'ai' && k !== 'sc') big = 1; if (p.chg) p.chg.add(k); if (patch[k] === null) delete next[k]; else next[k] = patch[k]; }
  // velikost celku se počítá, jen když se mění velké údaje, poloha vozu se hlídá zvlášť
  if (big || !p.sz) p.sz = JSON.stringify(Object.assign({}, next, { car: 0, hit: 0, ai: 0, sc: 0 })).length;
  if (p.sz + JSON.stringify([patch.car, patch.hit, patch.ai, patch.sc]).length > MAXPRES) { p.sz = 0; return 413; }
  p.presence = next; p.v++; p.t = Date.now();
  broadcast(r); return 200;
}

// ---------------- WebSocket (bez závislostí, RFC 6455): jedno trvalé spojení místo POSTu na každou zprávu ----------------
function wsFrame(op, buf) {
  const n = buf.length, h = n < 126 ? Buffer.alloc(2) : n < 65536 ? Buffer.alloc(4) : Buffer.alloc(10); h[0] = 128 | op;
  if (n < 126) h[1] = n; else if (n < 65536) { h[1] = 126; h.writeUInt16BE(n, 2); } else { h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(n, 6); }
  return Buffer.concat([h, buf]);
}
let wsMsg = null, wsBuf = null; // stejná zpráva pro celou místnost se skládá jen jednou
class WsOut { // chová se jako odpověď EventSource, aby se rozesílání nemuselo lišit
  constructor(s) { this.s = s; }
  get writableLength() { return this.s.writableLength; }
  write(t) { if (this.s.destroyed || !this.s.writable) return; if (t[0] === ':') { this.s.write(wsFrame(9, Buffer.alloc(0))); return; } if (t !== wsMsg) { wsMsg = t; wsBuf = wsFrame(1, Buffer.from(t.slice(6, -2), 'utf8')); } this.s.write(wsBuf); }
  end(c) { const b = Buffer.alloc(c === 4001 ? 2 : 0); if (b.length) b.writeUInt16BE(c, 0); try { this.s.end(wsFrame(8, b)); } catch (e) {} const s = this.s; setTimeout(() => s.destroy(), 2e3).unref(); }
}
function upgrade(req, s, head) {
  s.on('error', () => {});
  const no = c => { try { s.end('HTTP/1.1 ' + c + ' ' + (http.STATUS_CODES[c] || 'Error') + '\r\nConnection: close\r\nContent-Length: 0\r\n\r\n'); } catch (e) {} };
  const u = new URL(req.url, 'http://x'), ip = ipOf(req), k = req.headers['sec-websocket-key'];
  if (u.pathname !== '/ws' || !/websocket/i.test(req.headers.upgrade || '') || !k || req.headers['sec-websocket-version'] !== '13') return no(400);
  const a = admit(u, ip); if (a.code) return no(a.code);
  s.setTimeout(0); s.setNoDelay(true);
  s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(k + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  const out = new WsOut(s), end = join(a, out, true, ip); let buf = head && head.length ? head : null, parts = [], plen = 0, seen = Date.now();
  const ka = setInterval(() => { if (Date.now() - seen > 45e3) { s.destroy(); return; } out.write(':'); }, 12e3);
  s.on('close', () => { clearInterval(ka); end(); }); s.on('end', () => s.end());
  const bad = () => { out.end(); };
  const take = b => {
    seen = Date.now(); buf = buf ? Buffer.concat([buf, b]) : b;
    while (buf && buf.length >= 2) {
      const fin = buf[0] & 128, op = buf[0] & 15, mask = buf[1] & 128; let n = buf[1] & 127, o = 2;
      if (!mask || buf[0] & 112) return bad();
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); o = 4; } else if (n === 127) return bad();
      if (n + plen > 6e4) return bad();
      if (buf.length < o + 4 + n) return;
      const m = buf.subarray(o, o + 4), d = Buffer.from(buf.subarray(o + 4, o + 4 + n)); for (let i = 0; i < n; i++) d[i] ^= m[i & 3];
      buf = buf.length > o + 4 + n ? buf.subarray(o + 4 + n) : null;
      if (op === 8) { out.end(); return; } if (op === 9) { s.write(wsFrame(10, d)); continue; } if (op === 10) continue; if (op === 2) return bad();
      parts.push(d); plen += n; if (!fin) continue;
      const t = parts.length > 1 ? Buffer.concat(parts) : parts[0]; parts = []; plen = 0;
      let j; try { j = JSON.parse(t.toString('utf8')); } catch (e) { continue; } if (!j || typeof j !== 'object' || Array.isArray(j)) continue;
      try { const c = put(a.name, a.id, a.key, j); if (j.leave || c === 403 || c === 409) { out.end(); return; } } catch (e) { console.error('zpráva', e.message); }
    }
  };
  s.on('data', b => { if (s.writableEnded) return; take(b); }); if (buf) { const h = buf; buf = null; take(h); }
}
function handle(req, res) {
  const u = new URL(req.url, 'http://x'), ip = ipOf(req);
  res.setHeader('X-Content-Type-Options', 'nosniff'); res.setHeader('Referrer-Policy', 'no-referrer'); res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.method === 'OPTIONS') { res.setHeader('Access-Control-Allow-Headers', '*'); res.end(); return; }

  if (u.pathname.startsWith('/api/') && req.method === 'POST') {
    body(req, res, 6e5, async d => {
      let out; try { out = await api(u.pathname.slice(5), d, ip); } catch (e) { console.error('api', e.message); out = { err: 'Chyba serveru/databáze, zkus to znovu.' }; }
      res.setHeader('Content-Type', 'application/json'); res.setHeader('Cache-Control', 'no-store'); res.end(JSON.stringify(out));
    });
    return;
  }
  if (u.pathname === '/health') { res.end('ok'); return; }
  if (u.pathname === '/nb') { // jen zvonek „zeptej se na zprávy“, žádné údaje hráče; obsah si hra vyžádá přihlášená přes /api/inbox
    if ((conns.get(ip) || 0) >= MAXCONN || bells.size >= 1500) { res.writeHead(429); res.end(); return; }
    conns.set(ip, (conns.get(ip) || 0) + 1); res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.write('retry: 4000\n\n'); bells.add(res); const ka = setInterval(() => { try { res.write(': k\n\n'); } catch (e) {} }, 25000);
    req.on('close', () => { clearInterval(ka); bells.delete(res); const n = (conns.get(ip) || 1) - 1; if (n > 0) conns.set(ip, n); else conns.delete(ip); }); return;
  }
  if (u.pathname === '/ev') {
    const a = admit(u, ip); if (a.code) { res.writeHead(a.code); res.end(); return; }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    req.socket.setNoDelay(true);
    res.write('retry: 1000\n\n');
    const end = join(a, res, u.searchParams.get('d') === '1', ip);
    const ka = setInterval(() => { try { res.write(': k\n\n'); } catch (e) {} }, 15000);
    req.on('close', () => { clearInterval(ka); end(); });
    return;
  }

  if (u.pathname === '/p' && req.method === 'POST') {
    body(req, res, 6e4, d => {
      const code = put(clean(d.room), clean(d.id), keyOf(d.k), d);
      if (code !== 200) { res.writeHead(code); res.end(); return; }
      res.setHeader('Content-Type', 'application/json'); res.end('{}');
    });
    return;
  }

  if (req.method !== 'GET' && req.method !== 'HEAD') { res.writeHead(405); res.end(); return; }
  if (u.pathname === '/spravce/') { res.writeHead(302, { Location: '/spravce' }); res.end(); return; }
  const f = u.pathname === '/' || u.pathname === '/spravce' ? '/index.html' : u.pathname === '/statistiky' ? '/statistiky.html' : u.pathname;
  if (!PUB.test(f) && f !== '/statistiky.html') { res.writeHead(404); res.end('Nenalezeno'); return; }
  const fp = path.join(DIR, f);
  fs.readFile(fp, (e, data) => {
    if (e) { res.writeHead(404); res.end('Nenalezeno'); return; }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(fp)] || 'application/octet-stream', 'Cache-Control': f.endsWith('.mp4') ? 'public, max-age=604800' : 'no-cache' });
    res.end(data);
  });
}
server.on('upgrade', (req, s, head) => { try { upgrade(req, s, head); } catch (e) { console.error('spojení', e.message); s.destroy(); } });
server.keepAliveTimeout = 65000; server.headersTimeout = 70000; server.requestTimeout = 60000; server.maxHeadersCount = 60;
server.listen(PORT, () => {
  console.log('Formula Ultimate server běží.');
  console.log('  Na tomto počítači:  http://localhost:' + PORT);
  for (const list of Object.values(os.networkInterfaces()))
    for (const a of list || []) if (a.family === 'IPv4' && !a.internal) console.log('  Pro kamarády ve stejné síti:  http://' + a.address + ':' + PORT);
  console.log('Ranked: ' + (RK ? 'zapnuto' : 'vypnuto (chybí ranked.js)'));
  console.log('Účty hráčů: ' + (UP_URL ? 'databáze Upstash Redis' : 'soubor ' + DB_FILE + ' (pro trvalé uložení na Renderu nastav Upstash)'));
  console.log('Okno nezavírej, dokud hrajete. Ukončení: Ctrl+C');
});
