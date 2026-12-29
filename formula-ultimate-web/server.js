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
  if (!r) { if (rooms.size >= MAXROOMS) return null; r = { peers: new Map(), clients: new Map(), timer: null, last: 0 }; rooms.set(name, r); }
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
    for (const res of r.clients.values()) { try { res.write(res.fuD ? part || (part = delta(r)) : full || (full = snapshot(r))); } catch (e) {} }
    for (const p of r.peers.values()) if (p.chg) p.chg.clear();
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
  for (const k of ['la', 'cr', 'on', 'mi', 'km', 'op', 'ra', 'wi', 'po']) r[k] = num(o[k]);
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
async function admin(u, d) {
  if (!ADMIN || u !== ADMIN) return { err: 'forbidden' };
  if (d.op === 'get') { admW = Date.now(); const a = await KV.hgetall('fu:adm:st'); return { p: Object.keys(a).map(id => Object.assign(parse(a[id]), { id })), m: (await msgs()).slice(0, 100) }; }
  if (d.op === 'send') {
    const t = (typeof d.t === 'string' ? d.t : '').trim().slice(0, 200), g = obj(d.g); if (!t) return { err: 'bad' };
    let to = 'all'; if (d.to !== null && d.to !== undefined) { if (!Array.isArray(d.to)) return { err: 'bad' }; const a = await KV.hgetall('fu:adm:st'); to = [...new Set(d.to)].filter(x => typeof x === 'string' && Object.prototype.hasOwnProperty.call(a, x)).slice(0, 500); if (!to.length) return { err: 'bad' }; }
    const old = await msgs(); for (const m of old.slice(199)) await KV.hdel('fu:adm:msg', m.id);
    const id = 'm' + Date.now().toString(36) + crypto.randomBytes(4).toString('hex'), f = String(parse(await KV.get('fu:u:' + u)).n || u).slice(0, 16);
    await KV.hset('fu:adm:msg', id, JSON.stringify({ t, to, from: u, f, g: { m: Math.floor(num(g.m, 100000)), c: [0, 1, 2, 3].includes(g.c) ? g.c : null, l: g.l === 'og' ? 'og' : null }, ts: Date.now() })); msgNew(); return { ok: 1, id };
  }
  if (d.op === 'gift') { giftOn = { og: d.og ? 1 : 0, code: d.code ? 1 : 0 }; giftT = Date.now(); await KV.hset('fu:adm:gift', 'on', JSON.stringify(giftOn)); return { ok: 1, on: giftOn }; }
  if (d.op === 'badge') { const id = clean(d.id), k = keyOf(d.k); if (!id || !k) return { err: 'bad' }; if (admP.size > 20) admP.delete(admP.keys().next().value); admP.set(id, { k }); badge(id); return { ok: 1 }; }
  if (d.op === 'spec') { const id = typeof d.id === 'string' ? d.id : ''; if (id === u || !(await KV.get('fu:u:' + id))) return { err: 'bad' }; const c = spyOf(id) || 'wt-' + crypto.randomBytes(10).toString('hex'); spies.set(id, { c, t: Date.now() }); return { ok: 1, c }; }
  if (d.op === 'unspec') { spies.delete(d.id); return { ok: 1 }; }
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
const isAdmP = (id, key) => { const a = admP.get(id); return !!a && a.k === key; };
const badge = id => { for (const r of rooms.values()) { const p = r.peers.get(id); if (p && isAdmP(id, p.key) && !p.presence.adm) { p.presence = Object.assign({}, p.presence, { adm: 1 }); p.v++; if (p.chg) p.chg.add('adm'); broadcast(r); } } };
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
const frN = async u => String(parse(await KV.get('fu:u:' + u)).n || u);
const frInv = u => (frI.get(u) || []).filter(i => Date.now() - i.t < 5 * 60e3);
const frCnt = async u => { let n = 0; for (const v of (await frGet(u)).values()) if (v.s === 'in') n++; return n; };
async function friends(u, d) {
  const o = await frGet(u);
  if (d.op === 'list') { const now = Date.now(), l = []; for (const [id, v] of o) { if (v.s === 'no') continue; const p = v.s === 'f' && frP.get(id), on = !!p && now - p.t < 40e3; l.push({ id, n: v.n || id, s: v.s, on: on ? 1 : 0, i: on ? p.i : -1, w: on ? p.w : '', ...(ADMIN && id === ADMIN ? { adm: 1 } : {}) }); } return { l, inv: frInv(u) }; }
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
async function api(name, d, ip) {
  if (name === 'rkq' ? rate('rkq|' + ip, 600, 60e3) : rate('api|' + ip, 240, 60e3)) return { err: 'Příliš mnoho požadavků, zkus to za chvíli.' };
  if (name === 'web') return WS ? WS.count(d, ip) : { err: 'unknown' }; // anonymní počítadlo webu
  if (/^rk[a-z]+$/.test(name)) return RK ? RK.api(name, d, ip) : { err: 'norank' };
  if (name === 'gift') return gift(d, ip);
  // adresa pro hlášení chyb jen přihlášeným, aby ji nesbírali roboti
  if (name === 'ping') return { ok: 1, bug: d.tok && process.env.BUG_MAIL && (await who(d.tok)) ? process.env.BUG_MAIL : '' };
  if (name === 'register' || name === 'login') {
    if (limited(ip)) return { err: 'Příliš mnoho pokusů, zkus to za pár minut.' };
    const u = (typeof d.u === 'string' ? d.u : '').trim(), p = typeof d.p === 'string' ? d.p : '';
    if (!UNAME.test(u)) return { err: 'Jméno musí mít 3–16 znaků (písmena bez diakritiky, čísla, _ . -).' };
    if (p.length > 64 || p.length < (name === 'register' ? 8 : 6)) return { err: name === 'register' ? 'Heslo musí mít 8 až 64 znaků.' : 'Špatné jméno nebo heslo.' };
    if (name === 'register' && p.toLowerCase().includes(u.toLowerCase())) return { err: 'Heslo nesmí obsahovat tvoje jméno.' };
    const key = 'fu:u:' + u.toLowerCase();
    const uk = '@' + u.toLowerCase(); if (name === 'login' && limited(uk)) return { err: 'Příliš mnoho pokusů, zkus to za pár minut.' };
    if (name === 'register') {
      if (ADMIN && u.toLowerCase() === ADMIN) return { err: 'Tohle jméno je vyhrazené pro správce hry.' };
      if (rate('reg|' + ip, 6, 3600e3)) return { err: 'Z tohoto připojení vzniklo moc účtů, zkus to za hodinu.' };
      const salt = crypto.randomBytes(16).toString('hex'), hash = (await scryptP(p, salt)).toString('hex');
      if (!(await KV.setnx(key, JSON.stringify({ n: u, salt, hash, c: Date.now() })))) return { err: 'Tohle jméno už někdo má.' };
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
      const n = String(d.n || 'Jezdec').replace(/[<>"&]/g, '').trim().slice(0, 12) || 'Jezdec', c = String(d.c || '').replace(/[^A-Za-zÁ-ž0-9]/g, '').slice(0, 3).toUpperCase(), nat = /^[a-z]{2}$/.test(d.nat) ? d.nat : '';
      const all = await KV.hgetall(key); let old = null; try { old = all[id] && JSON.parse(all[id]); } catch (e) {}
      if (!old || t < old.t || old.n !== n || old.c !== c || old.nat !== nat) await KV.hset(key, id, JSON.stringify({ n, c, nat, t: old && old.t < t ? old.t : +t.toFixed(3), ts: Date.now() }));
      all[id] = JSON.stringify({ n, c, t: old && old.t < t ? old.t : t });
      const rows = lbRows(all, m); return { ok: 1, rank: rows.findIndex(r => r.id === id) + 1, best: old && old.t < t ? old.t : t };
    }
    const acc = await who(d.tok), myId = acc ? 'u:' + acc : ''; const rows = lbRows(await KV.hgetall(key), m), mi = rows.findIndex(r => r.id === myId); return { rows: rows.slice(0, 50).map(r => ({ n: r.n, c: r.c, nat: r.nat || '', t: r.t, me: r.id === myId ? 1 : 0, ...(ADMIN && r.id === 'u:' + ADMIN ? { adm: 1 } : {}) })), total: rows.length, rank: mi + 1, mine: mi >= 0 ? rows[mi].t : 0 };
  }
  const u = await who(d.tok); if (!u) return { err: 'auth' };
  if (name === 'load') { const raw = await KV.get('fu:u:' + u); let n = u; try { n = JSON.parse(raw).n; } catch (e) {} const h = await KV.hgetall('fu:p:' + u), data = {}; for (const k in h) { try { data[k] = JSON.parse(h[k]); } catch (e) {} } return { u: n, data }; }
  if (name === 'save') {
    const k = typeof d.k === 'string' ? d.k : '', v = d.v, t = Math.min(Date.now() + 6e4, +d.t || Date.now());
    if (!PKEY.test(k) || typeof v !== 'string' || v.length > 400000) return { err: 'bad' };
    if (rate('save|' + u, 60, 60e3)) return { err: 'rate' };
    await KV.hset('fu:p:' + u, k, JSON.stringify({ v, t })); return { ok: 1 };
  }
  if (name === 'stget') return { o: parse((await KV.hgetall('fu:adm:st'))[u]) };
  if (name === 'stput') { if (rate('st|' + u, 30, 60e3)) return { err: 'rate' }; const n = parse(await KV.get('fu:u:' + u)).n || u; await KV.hset('fu:adm:st', u, JSON.stringify(statOf(d.o, n))); return Object.assign({ ok: 1 }, Date.now() - admW < 20e3 ? { w: 1 } : {}, spyOf(u) ? { sp: spyOf(u) } : {}); }
  if (name === 'inbox') { // hráč dostane jen zprávy pro všechny a pro sebe, bez seznamu ostatních příjemců
    const l = (await msgs()).filter(m => Date.now() - m.ts < 30 * 864e5 && ((m.to === 'all' && m.from !== u) || (Array.isArray(m.to) && m.to.includes(u)))).slice(0, 20).map(m => ({ id: m.id, t: m.t, f: m.f || '', g: m.g, ts: m.ts })); const w = Date.now() - admW < 20e3 ? { w: 1 } : {}, z = obj(d.z); if (frP.size > 5000) frP.clear(); frP.set(u, { t: Date.now(), i: Number.isInteger(z.i) && z.i >= 0 && z.i < 100 ? z.i : -1, w: /^[a-z]$/.test(z.w) ? z.w : 'm' }); return Object.assign({ l, me: u, fr: await frCnt(u), inv: frInv(u) }, w, spyOf(u) ? { sp: spyOf(u) } : {}, ADMIN && u === ADMIN ? { adm: 1 } : {});
  }
  if (name === 'fr') return friends(u, d);
  if (name === 'webstat') return !ADMIN || u !== ADMIN ? { err: 'forbidden' } : WS ? WS.get() : { err: 'unknown' };
  if (name === 'adm') return admin(u, d);
  if (name === 'logout') { frP.delete(u); await KV.del('fu:t:' + sha(d.tok)); whoC.delete('fu:t:' + sha(d.tok)); return { ok: 1 }; }
  return { err: 'unknown' };
}

// ---------------- ranked (hledání soupeřů, rating, sezóny) ----------------
let RK = null;
try { RK = require('./ranked.js')({ KV, who, rooms, room, broadcast, drop, keyOf, rate, persist: !!UP_URL || !process.env.RENDER }); } catch (e) { console.error('ranked se nespustil:', e.message); }

// ---------------- statistiky webu (počty návštěv, spuštění bety a stažení) ----------------
let WS = null;
try { WS = require('./webstat.js')({ KV, redis: UP_URL ? redis : null, rate }); } catch (e) { console.error('statistiky webu se nespustily:', e.message); }
if (WS) process.once('SIGTERM', () => { const end = () => process.exit(0); setTimeout(end, 5e3); WS.flush().then(end, end); }); // Render server uspává a restartuje, počty se před tím uloží

const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.png': 'image/png', '.json': 'application/json', '.webmanifest': 'application/manifest+json', '.txt': 'text/plain; charset=utf-8', '.mp4': 'video/mp4' };
// Ven se dávají jen soubory hry, nic jiného ze složky serveru.
const PUB = /^\/(index\.html|sw\.js|manifest\.webmanifest|manifest\.json|favicon\.ico|[\w\-]+\.png|menu[123]\.mp4|icons\/[\w\-]+\.png)$/;
const server = http.createServer((req, res) => {
  try { handle(req, res); } catch (e) { console.error('požadavek', e.message); try { res.writeHead(400); res.end(); } catch (x) {} }
});
function body(req, res, max, done) {
  const c = []; let n = 0, over = 0;
  req.on('data', x => { n += x.length; if (n > max) { if (!over) { over = 1; try { res.writeHead(413); res.end(); } catch (e) {} req.destroy(); } } else c.push(x); });
  req.on('error', () => {});
  req.on('end', () => { if (over) return; let d; try { d = JSON.parse(Buffer.concat(c).toString('utf8') || '{}'); } catch (e) { d = null; } if (!d || typeof d !== 'object' || Array.isArray(d)) { res.writeHead(400); res.end(); return; } Promise.resolve().then(() => done(d)).catch(e => { console.error('požadavek', e.message); try { res.writeHead(500); res.end(); } catch (x) {} }); });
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
  if (u.pathname === '/ev') {
    const name = clean(u.searchParams.get('room')), id = clean(u.searchParams.get('id')), key = keyOf(u.searchParams.get('k'));
    if (!name || !id) { res.writeHead(400); res.end(); return; }
    if (/^r-rk-/.test(name) && !(RK && RK.gate(name, id, key))) { res.writeHead(403); res.end(); return; } // do ranked závodu smí jen vylosovaní hráči
    if (/^r-wt-/.test(name) && !spyRoom(name)) { res.writeHead(403); res.end(); return; } // sledování: jen platný kód od správce
    if ((conns.get(ip) || 0) >= MAXCONN) { res.writeHead(429); res.end(); return; }
    const r = room(name); if (!r) { res.writeHead(503); res.end(); return; }
    const was = r.peers.get(id); if (was && was.key !== key) { res.writeHead(403); res.end(); return; }
    if (!was && r.peers.size >= (name === '@lobby' ? 200 : /^r-wt-/.test(name) ? 2 : MAXP)) { res.writeHead(429); res.end(); return; }
    conns.set(ip, (conns.get(ip) || 0) + 1);
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    req.socket.setNoDelay(true);
    res.write('retry: 1000\n\n');
    const old = r.clients.get(id); if (old) { try { old.end(); } catch (e) {} }
    res.fuD = u.searchParams.get('d') === '1'; r.clients.set(id, res);
    if (!r.peers.has(id)) r.peers.set(id, { presence: isAdmP(id, key) ? { adm: 1 } : {}, v: 0, t: Date.now(), key, chg: new Set(isAdmP(id, key) ? ['adm'] : []) });
    res.write(snapshot(r)); broadcast(r);
    const ka = setInterval(() => { try { res.write(': k\n\n'); } catch (e) {} }, 15000);
    req.on('close', () => { clearInterval(ka); { const n = (conns.get(ip) || 1) - 1; if (n > 0) conns.set(ip, n); else conns.delete(ip); } if (r.clients.get(id) === res) drop(name, id); });
    return;
  }

  if (u.pathname === '/p' && req.method === 'POST') {
    body(req, res, 6e4, d => {
      const name = clean(d.room), id = clean(d.id), key = keyOf(d.k);
      if (!name || !id) { res.writeHead(400); res.end(); return; }
      const r = rooms.get(name), p = r && r.peers.get(id);
      if (p && p.key !== key) { res.writeHead(403); res.end(); return; }
      if (d.leave) { if (p) { if (r.rk && RK) RK.left(name, id); drop(name, id); } res.end('{}'); return; }
      if (!p || rate('p|' + name + '|' + id, 400, 5e3)) { res.writeHead(p ? 429 : 409); res.end(); return; } // zapisovat smí jen připojený hráč
      const raw = d.patch && typeof d.patch === 'object' && !Array.isArray(d.patch) ? d.patch : {}, patch = r.rk && RK ? RK.patch(name, id, raw) : raw, next = Object.assign({}, p.presence);
      if (r.rk && raw.car === null) delete next.car;
      for (const k of Object.keys(patch)) { if (!PRK.has(k)) continue; if (p.chg) p.chg.add(k); if (patch[k] === null) delete next[k]; else next[k] = patch[k]; }
      if (JSON.stringify(next).length > MAXPRES) { res.writeHead(413); res.end(); return; }
      p.presence = next; p.v++; p.t = Date.now();
      broadcast(r);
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
