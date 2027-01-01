// Formula Ultimate – RANKED: hledání soupeřů, závod řízený a měřený serverem, rating, ligy, sezóny.
// Rating počítá jen tenhle soubor. Hra hráče posílá pouze polohu vozu, umístění a body z ní server nikdy nepřebírá.
const crypto = require('crypto');
const TR = require('./ranked-tracks.js');

// ---------------- nastavení ----------------
const START = 1000, LG = [0, 1000, 1500, 2000, 2500, 3000]; // Bronze, Silver, Gold, Platinum, Diamond, Champion
const MAXN = 12, K = 60, DIV = 1000, KEEP = 0.6;            // hráčů v závodě, síla změny, šířka Elo, kolik z odchylky od 1000 zůstane po sezóně
const DAY = 864e5, SLEN = +process.env.RK_SEASON_MS || 56 * DAY, EPOCH = +process.env.RK_EPOCH || Date.UTC(2026, 11, 22, 23, 0, 0);
const CLOSE = Math.min(15 * 60e3, SLEN / 10);               // tak dlouho před koncem sezóny se už nehledá závod
const QWAIT = +process.env.RK_QWAIT || 15e3, LOBBY = +process.env.RK_LOBBY || 12e3; // čekání na další soupeře, seznam účastníků před závodem
const NAMES = [['První světla', 'First Lights'], ['Plný plyn', 'Full Throttle'], ['Jarní Grand Prix', 'Spring Grand Prix'], ['Letní tempo', 'Summer Pace'], ['Noční závody', 'Night Races'], ['Podzimní déšť', 'Autumn Rain'], ['Zimní mistři', 'Winter Masters']];
const TITLES = { l2: 1, l3: 1, l4: 1, l5: 1, w1: 1, w10: 1, w50: 1, g100: 1 }; // tituly za ligy a výsledky, za sezónu navíc s<N>c (mistr) a s<N>p (stupně vítězů)
const league = r => { let i = 0; while (i < 5 && r >= LG[i + 1]) i++; return i; };
const fK = n => n <= 2 ? .7 : n == 3 ? .75 : n == 4 ? .8 : n == 5 ? .85 : n == 6 ? .9 : n < 10 ? .95 : 1;
const pairW = n => n < 3 ? 1 : n == 3 ? .7 : n == 4 ? .5 : n == 5 ? .35 : n < 10 ? .2 : .1; // kolikátý vzájemný závod za 24 hodin
const J = s => { try { return s ? JSON.parse(s) : null; } catch (e) { return null; } };
const num = x => typeof x == 'number' && isFinite(x);

module.exports = function (ctx) {
  const { KV, who, rooms, room, broadcast, drop, keyOf, rate } = ctx, now = ctx.now || Date.now, rnd = ctx.random || Math.random;
  if (process.env.RK_TRACK) ctx.track = +process.env.RK_TRACK; if (process.env.RK_LAPS) ctx.laps = +process.env.RK_LAPS; // jen pro zkoušky
  let chain = Promise.resolve();
  const lock = f => { const p = chain.then(f, f); chain = p.catch(() => {}); return p; }; // zápisy ratingu jdou vždy jeden po druhém

  // ---------------- sezóny ----------------
  const seasonAt = t => Math.max(1, Math.floor((t - EPOCH) / SLEN) + 1), t0Of = n => EPOCH + (n - 1) * SLEN;
  const sInfo = n => ({ n, nm: (NAMES[n - 1] || ['Sezóna ' + n, 'Season ' + n]), t0: t0Of(n), t1: t0Of(n + 1) });
  const finC = new Map();
  const cmp = (a, b) => b.r - a.r || b.w - a.w || a.g - b.g || (a.u < b.u ? -1 : 1);
  async function board(n) { const h = await KV.hgetall('fu:rk:s:' + n), a = []; for (const u in h) { const o = J(h[u]); if (o && num(o.r)) a.push(Object.assign({ u }, o)); } return a.sort(cmp); }
  // Uzamčení sezóny: konečné pořadí se zapíše jednou a už se nemění.
  async function finalOf(n) {
    if (finC.has(n)) return finC.get(n);
    let f = J(await KV.get('fu:rk:s:' + n + ':fin'));
    if (!f) { const a = await board(n); await KV.setnx('fu:rk:s:' + n + ':fin', JSON.stringify({ n, at: now(), tot: a.length, rows: a.slice(0, 2000).map(x => [x.u, x.n, x.nat || '', x.r, x.w, x.g, x.p]) })); f = J(await KV.get('fu:rk:s:' + n + ':fin')); }
    if (f) finC.set(n, f); return f;
  }
  const soft = r => Math.round(START + KEEP * (r - START));

  // ---------------- hráč ----------------
  const fresh = (u, n, s) => ({ u, n, nat: '', r: START, pk: START, hl: league(START), g: 0, w: 0, p: 0, dnf: 0, gs: 0, gn: 0, s, sg: 0, sw: 0, sp: 0, spk: START, h: [], ap: [], opp: {}, ipg: [], rw: {}, ti: '', dec: 1, sh: [], ntc: [], q: [], nid: 0 });
  const note = (p, o) => { o.id = ++p.nid; o.t = now(); p.ntc.push(o); if (p.ntc.length > 12) p.ntc.shift(); };
  const give = (p, id) => { if (p.rw[id]) return 0; p.rw[id] = now(); return 1; };
  const saveP = p => KV.set('fu:rk:p:' + p.u, JSON.stringify(p));
  // Načte hráče a případně ho převede do aktuální sezóny (historie, odměny, posun ratingu k 1000). Volá se jen uvnitř lock().
  async function getP(u, create) {
    const s = seasonAt(now()); let p = J(await KV.get('fu:rk:p:' + u));
    if (!p) { if (!create) return null; const a = J(await KV.get('fu:u:' + u)); return fresh(u, a && a.n || u, s); }
    if (p.g > 0) for (let i = 0; i <= Math.min(5, p.hl | 0); i++) give(p, 'liv' + i); // livery za každou ligu, kam se hráč dostal (i zpětně)
    if (p.s >= s) return p;
    while (p.s < s) {
      const n = p.s, f = await finalOf(n), r0 = p.r; p.r = soft(r0);
      if (p.sg > 0) {
        const i = f ? f.rows.findIndex(x => x[0] === u) : -1, pos = i + 1, lg = league(r0), rw = [], add = id => { if (give(p, id)) rw.push(id); };
        add('liv' + lg); add('tr' + n + '_' + (pos == 1 ? 1 : pos == 2 ? 2 : pos == 3 ? 3 : pos > 0 && pos <= 10 ? 10 : 'l' + lg));
        if (pos == 1) add('ti_s' + n + 'c'); else if (pos == 2 || pos == 3) add('ti_s' + n + 'p');
        p.sh.push({ s: n, pos, tot: f ? f.tot : 0, r: r0, pk: p.spk, lg, g: p.sg, w: p.sw, p: p.sp, r2: p.r }); if (p.sh.length > 60) p.sh.shift();
        note(p, { k: 'season', s: n, pos, tot: f ? f.tot : 0, r0, r1: p.r, lg0: lg, lg1: league(p.r), rw });
      } else if (p.r != r0) note(p, { k: 'soft', s: n, r0, r1: p.r, lg0: league(r0), lg1: league(p.r) });
      p.s++; p.sg = p.sw = p.sp = 0; p.spk = p.r;
    }
    await saveP(p); return p;
  }
  const pub = p => ({ n: p.n, nat: p.nat, r: p.r, lg: league(p.r), pk: p.pk, hl: p.hl, g: p.g, w: p.w, p: p.p, dnf: p.dnf, s: p.s, sg: p.sg, sw: p.sw, sp: p.sp, spk: p.spk, ti: p.ti, rw: Object.keys(p.rw), sh: p.sh.slice(-20) });

  // ---------------- výpočet ratingu ----------------
  // rows: konečné pořadí [{u, r, dnf (1 zničený vůz, 2 opustil závod, 3 vyloučen), slow, ip}], hist(a,b) počet vzájemných závodů za 24 h, short 0..1 zkrácený závod
  function deltas(rows, hist, short) {
    const n = rows.length, k = K * fK(n) / Math.max(1, n - 1);
    return rows.map((a, i) => {
      let d = 0; const why = {};
      rows.forEach((b, j) => {
        if (i === j) return; const s = a.dnf && b.dnf ? .5 : i < j ? 1 : 0, e = 1 / (1 + Math.pow(10, (b.r - a.r) / DIV));
        let w = pairW(hist(a, b)); if (w < 1) why[a.ip && a.ip === b.ip ? 'ip' : 'rep'] = 1;
        if (s > e) { if (b.dnf >= 2 && b.early || b.slow) { w *= .35; why.weak = 1; } if (short < 1) { w *= short; why.short = 1; } if (e > .62) why.fav = 1; }
        d += w * (s - e);
      });
      d *= k; if (a.dnf == 1) d -= 5; if (a.dnf >= 2) d -= 10; if (a.dnf) why.dnf = a.dnf;
      if (i == 0 && !a.dnf && d < 1) d = 1; return { d: Math.round(d), why };
    });
  }
  // Zápis výsledku. Každý závod má své číslo, hráč si pamatuje už započítané závody, takže se nikdy nezapočítá dvakrát.
  async function applyRes(rec) {
    const s = seasonAt(now());
    for (const x of rec.rows) {
      const p = await getP(x.u, 1); if (p.ap.includes(rec.id)) { const o = p.h.find(q => q.id === rec.id); if (o && x.r0 == null) { x.r0 = o.r0; x.r1 = o.r1; } continue; }
      const r0 = p.r, l0 = league(r0), r1 = Math.max(0, r0 + x.d); x.r0 = r0; x.r1 = r1; const l1 = league(r1), rw = [];
      p.r = r1; p.n = x.n || p.n; if (x.nat) p.nat = x.nat; p.g++; p.sg++; p.gs += x.g || 0; p.gn++; if (p.gn > 20) { p.gs *= .5; p.gn *= .5; }
      if (x.dnf) p.dnf++; else { if (x.pos == 1) { p.w++; p.sw++; } if (x.pos <= 3 && x.pos < rec.rows.length) { p.p++; p.sp++; } else if (x.pos == 1) { p.p++; p.sp++; } }
      p.pk = Math.max(p.pk, r1); p.spk = Math.max(p.spk, r1); p.hl = Math.max(p.hl, l1);
      const add = id => { if (give(p, id)) rw.push(id); };
      for (let i = 2; i <= l1; i++) { add('em' + i); add('ti_l' + i); } for (let i = 0; i <= l1; i++) add('liv' + i); if (p.g >= 1) add('em1'); if (p.w >= 1) add('ti_w1'); if (p.w >= 10) add('ti_w10'); if (p.w >= 50) add('ti_w50'); if (p.g >= 100) add('ti_g100');
      if (l1 > l0) note(p, { k: 'up', r0, r1, lg0: l0, lg1: l1, rw }); else if (l1 < l0) note(p, { k: 'down', r0, r1, lg0: l0, lg1: l1, rw });
      x.lg0 = l0; x.lg1 = l1; x.rw = rw;
      const t = now(); for (const y of rec.rows) if (y.u !== x.u) (p.opp[y.u] = p.opp[y.u] || []).push(t);
      for (const v in p.opp) { p.opp[v] = p.opp[v].filter(q => t - q < DAY); if (!p.opp[v].length) delete p.opp[v]; }
      p.ipg = p.ipg.filter(q => t - q < DAY); if (x.same) p.ipg.push(t);
      p.h.push({ id: rec.id, t: rec.t, m: rec.m, pos: x.pos, n: rec.rows.length, dnf: x.dnf, d: r1 - r0, r0, r1, tm: x.tm, s }); if (p.h.length > 50) p.h.shift();
      p.ap.push(rec.id); if (p.ap.length > 60) p.ap.shift();
      await saveP(p); await KV.hset('fu:rk:s:' + p.s, p.u, JSON.stringify({ n: p.n, nat: p.nat, r: p.r, w: p.sw, g: p.sg, p: p.sp, ti: p.ti })); lbC.t = 0;
    }
    const pubRec = { id: rec.id, s, t: rec.t, m: rec.m, laps: rec.laps, rain: rec.rain, short: rec.short, rows: rec.rows.map(x => ({ n: x.n, nat: x.nat, pos: x.pos, dnf: x.dnf, tm: x.tm, pen: x.pen, d: x.r1 != null ? x.r1 - x.r0 : x.d, r0: x.r0, r1: x.r1, u: x.u })) };
    await KV.setnx('fu:rk:r:' + rec.id, JSON.stringify(pubRec));
    await KV.hdel('fu:rk:pend', rec.id);
  }
  // Po pádu serveru dopočítá závody, které se nestihly zapsat všem.
  const boot = () => lock(async () => { const h = await KV.hgetall('fu:rk:pend'); for (const id in h) { const r = J(h[id]); if (r) await applyRes(r); else await KV.hdel('fu:rk:pend', id); } });

  // ---------------- trať: poloha vozu na ose ----------------
  const TC = [];
  function geo(i) {
    if (TC[i]) return TC[i]; const t = TR[i], d = t.d.split(','), n = t.k, X = new Float64Array(n), Z = new Float64Array(n); let x = 0, z = 0;
    for (let k = 0; k < n; k++) { x += +d[2 * k]; z += +d[2 * k + 1]; X[k] = x / 10; Z[k] = z / 10; }
    return TC[i] = { X, Z, n, L: t.L, ds: t.L / n, lt: t.lt, min: Math.max(t.mt, t.lt * .72) };
  }
  function locate(g, x, z, a, b, s0) { // nejbližší bod osy v úseku a..b metrů od startovní čáry (může být záporné i přes víc kol), při shodě ten blíž minulé poloze s0
    let bc = 1e18, bd = 0, bs = 0; const j0 = Math.floor(a / g.ds), j1 = Math.min(j0 + g.n, Math.ceil(b / g.ds));
    for (let j = j0; j < j1; j++) {
      const p = ((j % g.n) + g.n) % g.n, q = (p + 1) % g.n, dx = g.X[q] - g.X[p], dz = g.Z[q] - g.Z[p], l = dx * dx + dz * dz || 1;
      let t = ((x - g.X[p]) * dx + (z - g.Z[p]) * dz) / l; t = t < 0 ? 0 : t > 1 ? 1 : t; const ex = x - g.X[p] - dx * t, ez = z - g.Z[p] - dz * t, d = Math.sqrt(ex * ex + ez * ez), s = (j + t) * g.ds, c = d + .02 * Math.abs(s - s0); if (c < bc) { bc = c; bd = d; bs = s; }
    }
    return { s: bs, d: bd };
  }

  // ---------------- fronta ----------------
  const Q = new Map(), M = new Map(), IN = new Map(), cool = new Map(); // fronta u->hráč, závody, u->závod, zákaz hledání do času
  const range = (w) => w > 120e3 ? 1e9 : 100 + 8 * Math.min(45, w / 1000) + 25 * Math.max(0, w / 1000 - 45);
  function match() {
    const t = now(); for (const [u, q] of Q) if (t - q.seen > 9e3) Q.delete(u);
    if (Q.size < 2 || M.size > 60) return; const l = [...Q.values()].sort((a, b) => a.t0 - b.t0), used = new Set();
    for (const a of l) {
      if (used.has(a.u)) continue; const wa = t - a.t0;
      const c = l.filter(b => b !== a && !used.has(b.u) && Math.abs(b.r - a.r) <= Math.max(range(wa), range(t - b.t0))).sort((x, y) => Math.abs(x.r - a.r) - Math.abs(y.r - a.r)).slice(0, MAXN - 1);
      a.near = c.length + 1; if (!c.length) continue;
      const last = Math.max(a.t0, ...c.map(b => b.t0));
      if (c.length + 1 < MAXN && (wa < QWAIT || t - last < 4e3 && wa < QWAIT * 2.5)) continue;
      const g = [a, ...c]; g.forEach(b => { used.add(b.u); Q.delete(b.u); }); make(g);
    }
  }
  let recent = [];
  function pickTrack() { const c = TR.map((_, i) => i).filter(i => !recent.includes(i)), i = c[Math.floor(rnd() * c.length)]; recent.push(i); if (recent.length > 8) recent.shift(); return i; }
  function make(g, E) { // E = naplánovaný závod: pevná trať, kola a počasí, bez ratingu
    const id = crypto.randomBytes(8).toString('hex'), m = E ? E.m : ctx.track != null ? ctx.track : pickTrack(), L = TR[m].L, laps = E ? E.laps : ctx.laps || Math.max(2, Math.min(5, Math.round(16000 / L))), rain = E ? E.rain : rnd() < .16 ? 1 : 0, t = now();
    const pl = new Map(); g.forEach(q => { pl.set(q.id, { id: q.id, k: q.k, u: q.u, n: q.n, nat: q.nat, dv: q.dv, r: q.r, ip: q.ip, ga: q.ga, liv: q.liv, s: null, on: 0, off: 0, pen: 0, sp: 0, hi: -1, hq: [], cut: 0, lapT: [], ev: E ? 1 : 0 }); IN.set(q.u, id); });
    // Rošt: kdo dřív startoval častěji vzadu, stojí teď víc vepředu. Všichni mají stejné vozy a počasí.
    const gr = [...pl.values()].map(p => [p.id, -(p.ga || 0) + rnd() * 2]).sort((a, b) => a[1] - b[1]).map(x => x[0]);
    const ev = { nm: E ? 'EVENT' : 'RANKED', laps, rain, max: MAXN, ai: 0, fp: 0, q: 0, maps: [m], ph: 'lobby', seq: 0, wph: +(rnd() * 1.2 - 1.2).toFixed(3), std: {}, sk: [1, 1, 1, 1, 1, 1], tf: [1, 1, 1, 1, 1, 1], res: null, gr, rk: { id, st: 'lobby', at: t + LOBBY, pl: gr.map(i => { const p = pl.get(i); return [i, p.n, p.nat, p.r, p.dv || '']; }) } };
    const name = 'r-rk-' + id, r = room(name); if (!r) { g.forEach(q => { IN.delete(q.u); if (!E) Q.set(q.u, q); }); return null; }
    r.rk = id; r.peers.set('srv', { presence: { host: 1, ev }, v: 1, t, key: 'srv:' + crypto.randomBytes(16).toString('hex'), srv: 1, chg: new Set() });
    const o = { id, name, m, laps, rain, ev, pl, gr, t0: t, st: 'lobby', at: t + LOBBY, seq: 0, hits: 0, short: 1, E: E ? E.id : '' }; M.set(id, o); return o;
  }
  function push(m) { const r = rooms.get(m.name), p = r && r.peers.get('srv'); if (!p) return; p.presence = { host: 1, ev: m.ev }; p.v++; if (p.chg) p.chg.add('ev'); broadcast(r); }
  const setRk = (m, o) => { m.ev = Object.assign({}, m.ev, { rk: Object.assign({}, m.ev.rk, o) }); push(m); };
  function close(m) { if (!M.has(m.id)) return; M.delete(m.id); for (const p of m.pl.values()) if (IN.get(p.u) === m.id) IN.delete(p.u); const r = rooms.get(m.name); if (r) for (const id of [...r.peers.keys()]) drop(m.name, id); }
  // Kdo opustí rozjetý závod, chvíli nemůže hledat další (1, 5 a pak 15 minut).
  function quitPen(p) {
    if (p.ev) return; // z naplánovaného závodu jde odejít bez trestu v ranked
    lock(async () => { const q = await getP(p.u, 1), t = now(); q.q = q.q.filter(x => t - x < DAY); q.q.push(t); await saveP(q); cool.set(p.u, t + [60e3, 300e3, 900e3][Math.min(2, q.q.length - 1)]); }).catch(e => console.error('ranked', e.message));
    cool.set(p.u, now() + 60e3);
  }
  function voidM(m, why) { if (m.E) evVoid(m); m.st = 'void'; m.end = now(); setRk(m, { st: 'void', why }); for (const p of m.pl.values()) if (IN.get(p.u) === m.id) IN.delete(p.u); }

  // ---------------- závod ----------------
  const active = p => p.fin == null && !p.dead && !p.quit;
  function out(m, p, kind) { if (!active(p)) return; if (kind == 'dead') p.dead = 1; else { p.quit = 1; if (IN.get(p.u) === m.id) IN.delete(p.u); quitPen(p); setRk(m, { out: (m.ev.rk.out || []).concat(p.id) }); } p.outT = now(); }
  const gridS = i => -(8 + 14 * (i >> 1)); // na roštu stojí hráči po dvou vedle sebe, stejně jako rkGs ve hře
  function start(m) {
    const t = now(), wait = 6400 + rnd() * 1600; m.st = 'race'; m.goT = t + wait; m.racers = [...m.pl.values()].filter(p => !p.quit && !p.miss);
    const g = geo(m.m); m.racers.forEach(p => { p.gi = m.gr.indexOf(p.id); p.s = gridS(p.gi); p.tp = p.tr = m.goT; p.x0 = p.x; p.z0 = p.z; p.mv = m.goT; p.ms = p.s; }); m.D = m.laps * g.L;
    setRk(m, { st: 'go', go: m.goT });
  }
  function car(m, p, c) { // nová poloha od hráče
    if (!c || !num(c.x) || !num(c.z)) return; const t = now(); p.sk = c.sk; if (m.st == 'run' && c.sk === m.ev.seq) p.on = 1;
    p.x = c.x; p.z = c.z; if (m.st != 'race' || p.s == null) return;
    if (num(c.pen)) p.pen = Math.max(p.pen, Math.min(600, c.pen));
    if (!active(p)) { return; }
    if (t < m.goT) return;
    // p.tp = kdy byl vůz naposledy blízko osy. Dokud je od ní dál, hledá se v čím dál delším úseku, aby vlásenka nebo box nesvedly měření na špatné místo.
    const g = geo(m.m), gap = t - p.tr > 700, dt = Math.max(.02, gap ? (t - p.tp) / 1000 : Math.min(4, (t - p.tp) / 1000)), rt = (t - m.goT) / 1000, r = locate(g, c.x, c.z, p.s - Math.min(g.L * .3, dt * 60 + 60), p.s + Math.min(g.L * .6, dt * 110 + 40), p.s);
    if (r.d < 70) {
      let s = r.s; const cap = gridS(p.gi) + rt * 105 + 60; if (s > cap) s = cap;
      const j = s - p.s; if (j > 250 && !gap) p.cut += j / 55; // přeskočený kus trati se připočte jako čas
      const s0 = p.s, t0 = p.tr, lap0 = Math.floor(s0 / g.L), lap1 = Math.floor(s / g.L); p.s = s; if (r.d < 20 || gap) p.tp = t; if (s > p.ms + 8) { p.ms = s; p.mv = t; }
      for (let l = Math.max(0, lap0 + 1); l <= lap1 && l <= m.laps; l++) if (p.lapT[l] == null) { const x = (l * g.L - s0) / Math.max(.01, s - s0); p.lapT[l] = (t0 + (t - t0) * x - m.goT) / 1000; if (l >= 1 && p.lapT[l - 1] != null && p.lapT[l] - p.lapT[l - 1] < g.min) p.cheat = 1; }
      const near = p.s >= m.D - 45 && num(c.fin); if (p.crs == null && (p.lapT[m.laps] != null || near)) { p.crs = p.lapT[m.laps] != null ? p.lapT[m.laps] : rt; p.crT = t; }
    }
    p.tr = t;
    if (p.crs != null) { if (num(c.fin)) fin(p, c.fin); else if (t - p.crT > 1500) fin(p, null); } else if (c.dead) out(m, p, 'dead');
  }
  function fin(p, f) { p.fin = f != null && f >= p.crs - .6 && f <= p.crs + .1 ? f : Math.max(0, p.crs - .08); p.fpen = Math.max(p.pen, p.sp); }
  function result(m) {
    m.st = 'calc'; const g = geo(m.m), D = m.D, rs = m.racers; m.short = 1;
    const on = rs.filter(active); if (on.length && !rs.some(p => p.fin != null)) m.short = Math.max(.35, Math.min(1, Math.max(0, on[0].s / D) * 2)); // soupeři vypadli moc brzy
    for (const p of rs) { p.pt = Math.max(p.pen, p.sp) + p.cut; if (p.cheat) p.st = 2; else if (p.fin != null) p.st = 0; else if (!p.dead && !p.quit && (p.s >= .75 * D || on.length == 1 && on[0] === p && !rs.some(q => q.fin != null))) p.st = 1; else p.st = 2; p.dnf = p.st < 2 ? 0 : p.cheat ? 3 : p.quit ? 2 : 1; }
    rs.sort((a, b) => a.st - b.st || (a.st == 0 ? a.fin + a.pt - b.fin - b.pt : b.s - a.s));
    const bt = rs[0] && rs[0].fin != null ? rs[0].fin : 0, rows = rs.map((p, i) => ({ u: p.u, id: p.id, n: p.n, nat: p.nat, r: p.r, g: p.gi + 1, pos: i + 1, dnf: p.dnf, early: p.dnf >= 2 && p.s < .5 * D, slow: !p.dnf && p.fin != null && bt > 0 && p.fin > bt * 1.6, ip: p.ip, tm: p.fin != null && !p.cheat ? +(p.fin + p.pt).toFixed(3) : null, pen: Math.round(p.pt) }));
    if (m.E) return evRes(m, rows);
    lock(async () => {
      let rec = m.rec;
      if (!rec) { // spočítá se jednou; když pak selže databáze, zkouší se znovu jen zápis
        const P = {}; for (const x of rows) { P[x.u] = await getP(x.u, 1); x.r = P[x.u].r; x.same = rows.some(y => y !== x && y.ip && y.ip === x.ip) ? 1 : 0; }
        const t = now(), rec24 = a => a.filter(q => t - q < DAY).length;
        // Opakované závody se stejným soupeřem nebo ze stejného připojení mají pro oba čím dál menší váhu.
        const hist = (a, b) => { const n = Math.max(rec24(P[a.u].opp[b.u] || []), rec24(P[b.u].opp[a.u] || [])); return a.ip && a.ip === b.ip ? Math.max(n, rec24(P[a.u].ipg), rec24(P[b.u].ipg)) : n; };
        deltas(rows, hist, m.short).forEach((q, i) => { rows[i].d = q.d; rows[i].why = q.why; });
        rec = { id: m.id, t, m: m.m, laps: m.laps, rain: m.rain, short: m.short, rows }; await KV.hset('fu:rk:pend', m.id, JSON.stringify(rec)); m.rec = rec;
      }
      await applyRes(rec);
      m.st = 'res'; m.end = now(); setRk(m, { st: 'res', res: rec.rows.map(x => [x.id, x.n, x.nat, x.pos, x.tm, x.pen, x.dnf, x.r0, x.r1, Object.keys(x.why).join(','), x.rw || []]) });
      for (const p of m.pl.values()) if (IN.get(p.u) === m.id) IN.delete(p.u);
    }).catch(e => { console.error('ranked výsledek', e.message); m.tries = (m.tries || 0) + 1; if (m.tries < 5) { m.st = 'race'; m.wait = now() + 2000 * m.tries; } else voidM(m, 'db'); });
  }
  function step(m) {
    const t = now(), r = rooms.get(m.name);
    if (!r) { m.st = 'void'; close(m); return; }
    for (const p of m.pl.values()) if (r.peers.has(p.id)) { p.off = 0; p.was = 1; } else if (!p.off) p.off = t;
    const gone = p => p.left || p.off && t - p.off > 25e3;
    if (m.st == 'lobby') {
      const all = [...m.pl.values()], here = all.filter(p => !p.off); if (t < m.at) return; if (here.length < all.length && t < m.at + 8e3 && here.length < MAXN) { if (all.some(p => p.off && !p.left)) return; }
      for (const p of all) if (p.off) { p.miss = 1; if (IN.get(p.u) === m.id) IN.delete(p.u); if (p.left) quitPen(p); else if (!p.ev) cool.set(p.u, t + 30e3); }
      if (here.length < 2) { voidM(m, 'few'); return; }
      m.gr = m.gr.filter(id => !m.pl.get(id).miss); m.st = 'run'; m.runT = t; m.seq = 1; m.ev = Object.assign({}, m.ev, { ph: 'run', seq: 1, rd: 0, kind: 'race', map: m.m, sd: 0, goAt: 20, t0: t, gr: m.gr, rk: Object.assign({}, m.ev.rk, { st: 'load' }) }); push(m); return;
    }
    if (m.st == 'run') {
      const l = [...m.pl.values()].filter(p => !p.miss), ok = l.filter(p => p.on && !p.off); for (const p of l) if (p.left) p.miss = 1;
      const rest = l.filter(p => !p.miss); if (rest.length < 2) { l.filter(p => p.left).forEach(quitPen); voidM(m, 'few'); return; }
      if (ok.length < rest.length && t - m.runT < 45e3) return;
      for (const p of rest) if (!ok.includes(p)) { p.miss = 1; if (IN.get(p.u) === m.id) IN.delete(p.u); if (!p.ev) cool.set(p.u, t + 30e3); }
      if (ok.length < 2) { voidM(m, 'few'); return; }
      l.filter(p => p.left).forEach(quitPen); m.ev.rk.out = l.filter(p => p.miss).map(p => p.id); start(m); return;
    }
    if (m.st == 'race') {
      if (m.wait && t < m.wait) return; const g = geo(m.m), rt = (t - m.goT) / 1000;
      for (const p of m.racers) {
        if (!active(p)) continue; if (p.crs != null && t - p.crT > 1500) { fin(p, null); continue; }
        if (gone(p)) out(m, p, 'quit'); else if (rt > 45 && t - p.mv > 45e3) out(m, p, 'quit'); // stojí nebo jezdí mimo trať
      }
      const on = m.racers.filter(active), done = m.racers.filter(p => p.fin != null); if (done.length && !m.win) m.win = t;
      if (!on.length || on.length == 1 && !done.length || m.win && t - m.win > 75e3 || rt > g.lt * m.laps * 2.2 + 60) result(m); return;
    }
    if ((m.st == 'res' || m.st == 'void') && t - m.end > (m.st == 'res' ? 90e3 : 20e3)) close(m);
  }
  function tick() { for (const m of [...M.values()]) { try { step(m); } catch (e) { console.error('ranked závod', e.message); m.err = (m.err || 0) + 1; if (m.err > 20) close(m); } } }

  // ---------------- napojení na místnosti serveru ----------------
  const mOf = name => M.get(name.slice(5));
  const isRk = name => /^r-rk-/.test(name);
  const gate = (name, id, key) => { const m = mOf(name), p = m && m.pl.get(id); return !!(p && p.k === key && !p.miss && !p.left); };
  function left(name, id) { const m = mOf(name), p = m && m.pl.get(id); if (!p || p.left) return; p.left = 1; if (m.st == 'race' && m.racers.includes(p)) out(m, p, 'quit'); }
  // Co smí hráč v ranked místnosti zapsat: jen svůj vůz, vzhled a dotyky s vozy, které jsou opravdu blízko.
  function patch(name, id, b) {
    const m = mOf(name), p = m && m.pl.get(id), o = {}; if (!p) return o;
    if (b.me && typeof b.me == 'object') { // livery a polep z ranked smí mít jen ten, kdo je získal
      const me = Object.assign({}, b.me), l = me.liv, own = p.liv || [];
      if (l && typeof l == 'object') { const q = Object.assign({}, l); if (+q.pat >= 20 && +q.pat < 40 && !own.includes('liv' + (q.pat - 20)) && !(ctx.gifted && ctx.gifted(p.u, q.pat - 20))) q.pat = 5; if (+q.pat === 49 && !(ctx.adm && ctx.adm(p.u))) q.pat = 5; if (q.dec && !own.includes('em' + Math.floor(+q.dec))) delete q.dec; me.liv = q; }
      o.me = me;
    }
    if (b.car && typeof b.car == 'object') {
      if (b.car.gh && m.st == 'race' && now() > m.goT) { const t = now(); p.gh = (p.gh || 0) + Math.min(500, t - (p.ght || t)); p.ght = t; if (p.gh > 25e3) b.car.gh = 0; } else p.ght = 0; // průhledný (nesrazitelný) vůz jen krátce po vrácení na trať
      o.car = b.car; car(m, p, b.car);
    }
    if (Array.isArray(b.hit)) o.hit = b.hit.slice(-8).filter(h => {
      if (!h || typeof h != 'object') return false; const i = +h.i || 0; if (p.hok && p.hok[i]) return true; if (i <= p.hi) return false; const q = m.pl.get(h.to); if (!q || q === p || m.st != 'race' || p.x == null || q.x == null || Math.hypot(p.x - q.x, p.z - q.z) > 22) { p.hi = Math.max(p.hi, i); return false; }
      if (h.pen) { const t = now(); p.hq = p.hq.filter(x => t - x[1] < 10e3); if (p.hq.some(x => x[0] === q.id) || (p.hs = p.hs || {})[q.id] >= 15) { p.hi = Math.max(p.hi, i); return false; } h.pen = Math.max(0, Math.min(5, Math.round(+h.pen) || 0)); p.hq.push([q.id, t]); p.hs[q.id] = (p.hs[q.id] || 0) + h.pen; q.sp += h.pen; }
      p.hi = Math.max(p.hi, i); (p.hok = p.hok || {})[i] = 1; return true;
    });
    return o;
  }

  // ---------------- naplánované závody ----------------
  // Čas, trať, kola a výhru zadá správce. Místnost pak otevře i odstartuje server sám, správce u toho být nemusí. Výhru dostane vítěz jednou.
  const EV = new Map(), EQ = new Map(), EOPEN = 10 * 60e3, EWAIT = 10 * 60e3; let evOk = null; // plán, čekající hráči; otevřeno 10 minut předem, na druhého hráče se čeká 10 minut
  const evSave = e => KV.hset('fu:evt', e.id, JSON.stringify(e)).catch(x => console.error('závod', x.message));
  const evLoad = () => evOk = evOk || KV.hgetall('fu:evt').then(h => { for (const id in h) { const e = J(h[id]); if (!e || !num(e.t)) continue; if (e.st == 'run') { e.st = 'plan'; if (now() > e.t + EWAIT) e.st = 'off'; } EV.set(id, e); } }).catch(() => { evOk = null; });
  const evIn = e => { const q = EQ.get(e.id); if (!q) return []; for (const [u, x] of q) if (now() - x.seen > 9e3) q.delete(u); return [...q.values()]; };
  const evPub = e => ({ id: e.id, t: e.t, m: e.m, laps: e.laps, rain: e.rain, pz: e.pz, st: e.st, n: evIn(e).length, o: e.t - EOPEN, w: e.w || [] });
  // Hráči vidí nejbližší závod a ještě hodinu výsledek toho posledního.
  const evNext = () => { const t = now(), a = [...EV.values()].filter(e => (e.st == 'plan' || e.st == 'run') && e.t - t < 14 * DAY && t < e.t + 2 * EWAIT).sort((a, b) => a.t - b.t)[0], d = [...EV.values()].filter(e => e.st == 'done' && t - e.te < 3600e3).sort((a, b) => b.te - a.te)[0]; return { ev: a ? evPub(a) : null, evd: d ? { id: d.id, m: d.m, pz: d.pz, w: d.w } : null, now: t }; };
  function evTick() {
    const t = now();
    for (const e of EV.values()) {
      if (e.st != 'plan' || t < e.t) continue; const q = evIn(e).filter(x => !IN.has(x.u));
      if (q.length < 2) { if (t > e.t + EWAIT) { e.st = 'few'; e.te = t; EQ.delete(e.id); evSave(e); } continue; }
      const last = Math.max(...q.map(x => x.t0)); if (t - last < 6e3 && t < e.t + 20e3 && t - e.t < 60e3 || t - last < 3e3) continue; // kdo dorazí na poslední chvíli, ještě se vejde
      const k = Math.ceil(q.length / MAXN), rs = []; for (let i = 0; i < k; i++) { const g = q.filter((x, j) => j % k == i); g.forEach(x => Q.delete(x.u)); const m = make(g, e); if (m) { rs.push(m.id); g.forEach(x => EQ.get(e.id).delete(x.u)); } }
      if (rs.length) { e.st = 'run'; e.rs = rs; evSave(e); }
    }
  }
  const evEnd = (e, id) => { e.rs = (e.rs || []).filter(x => x !== id); if (!e.rs.length) { e.st = (e.w || []).length ? 'done' : 'few'; e.te = now(); } evSave(e); };
  function evVoid(m) { const e = EV.get(m.E); if (!e) return; if (!(e.w || []).length && (e.rs || []).length < 2 && now() < e.t + EWAIT) { e.rs = []; e.st = 'plan'; evSave(e); } else evEnd(e, m.id); }
  // Výsledek: rating se nemění. Číslo zprávy s výhrou je odvozené od závodu, takže se výhra nedá připsat dvakrát.
  function evRes(m, rows) {
    lock(async () => {
      const e = EV.get(m.E), w = rows[0] && !rows[0].dnf ? rows[0] : null;
      if (e && w && e.pz > 0) await ctx.prize(w.u, 'm' + m.id, w.nat === 'cz' || w.nat === 'sk' ? 'Gratulujeme, vyhrál jsi závod o ' + e.pz.toLocaleString('cs-CZ') + ' Kč! Tady je tvoje výhra.' : 'Congratulations, you won the prize race! Here is your prize.', e.pz);
      m.st = 'res'; m.end = now(); setRk(m, { st: 'res', res: rows.map(x => [x.id, x.n, x.nat, x.pos, x.tm, x.pen, x.dnf, 0, 0, '', []]), pz: w && e ? e.pz : 0 });
      for (const p of m.pl.values()) if (IN.get(p.u) === m.id) IN.delete(p.u);
      if (e) { if (w) (e.w = e.w || []).push({ n: w.n, nat: w.nat, tm: w.tm, k: rows.length }); evEnd(e, m.id); }
    }).catch(x => { console.error('závod výsledek', x.message); m.tries = (m.tries || 0) + 1; if (m.tries < 8) { m.st = 'race'; m.wait = now() + 2000 * m.tries; } else voidM(m, 'db'); });
  }
  // Volá jen správce (právo ověřuje server.js).
  async function evAdm(d) {
    await evLoad(); const t = now(), list = () => ({ ok: 1, l: [...EV.values()].sort((a, b) => b.t - a.t).slice(0, 12).map(evPub), now: t });
    if (d.op === 'evl') return list();
    if (d.op === 'evx') { const e = EV.get(typeof d.id == 'string' ? d.id : ''); if (!e || e.st == 'run') return { err: 'bad' }; EV.delete(e.id); EQ.delete(e.id); await KV.hdel('fu:evt', e.id); return list(); }
    const n = (v, a, b) => Number.isInteger(v) && v >= a && v <= b; if (!num(d.t) || d.t < t + 60e3 || d.t > t + 14 * DAY || !n(d.m, 0, TR.length - 1) || !n(d.laps, 1, 15) || !n(d.pz, 0, 50000)) return { err: 'bad' };
    if ([...EV.values()].filter(e => e.st == 'plan').length >= 8) return { err: 'full' }; if ([...EV.values()].some(e => e.st == 'plan' && Math.abs(e.t - d.t) < 20 * 60e3)) return { err: 'near' };
    const e = { id: crypto.randomBytes(6).toString('hex'), t: Math.round(d.t), m: d.m, laps: d.laps, rain: d.rain ? 1 : 0, pz: d.pz, st: 'plan' }; EV.set(e.id, e); await KV.hset('fu:evt', e.id, JSON.stringify(e));
    for (const o of [...EV.values()].filter(x => x.st != 'plan' && x.st != 'run').sort((a, b) => b.t - a.t).slice(12)) { EV.delete(o.id); KV.hdel('fu:evt', o.id).catch(() => {}); } return list();
  }
  // Hráč: přihlásit, čekat, odhlásit.
  async function evApi(u, d, ip) {
    await evLoad(); const e = EV.get(typeof d.ev == 'string' ? d.ev : ''), h = () => Object.assign(evNext(), { now: now() }); if (!e) return Object.assign(h(), { err: 'gone' });
    const t = now(), q = EQ.get(e.id) || new Map(); EQ.set(e.id, q); if (d.op === 'leave') { q.delete(u); return h(); }
    const id = typeof d.id == 'string' ? d.id.slice(0, 48).replace(/[^\w@.\-]/g, '') : '', k = keyOf(d.k); if (!id || !k || id == 'srv') return { err: 'bad' };
    const m = M.get(IN.get(u)); if (m) { const p = [...m.pl.values()].find(x => x.u === u); if (m.E === e.id && p && p.id === id && p.k === k && !p.left && !p.miss) return Object.assign(h(), { st: 'm', id: m.id, room: 'rk-' + m.id, at: m.ev.rk.at, m: m.m, laps: m.laps, rain: m.rain, pz: e.pz, pl: m.ev.rk.pl }); return Object.assign(h(), { err: 'busy' }); }
    if (e.st != 'plan') return Object.assign(h(), { err: e.st == 'run' || e.st == 'done' ? 'late' : 'gone' }); if (t < e.t - EOPEN) return Object.assign(h(), { err: 'soon' });
    let x = q.get(u); if (!x || t - x.seen > 9e3) { const p = await lock(() => getP(u, 1)); x = { u, n: ctx.hide ? ctx.hide(p.n) : p.n, r: p.r, nat: /^[a-z]{2}$/.test(d.nat) ? d.nat : p.nat, ga: 0, liv: Object.keys(p.rw), t0: t }; q.set(u, x); }
    x.id = id; x.k = k; x.ip = ip; x.seen = now(); if (d.dv === 'm' || d.dv === 't' || d.dv === 'p') x.dv = d.dv;
    return Object.assign(h(), { st: 'q', l: evIn(e).slice(0, 24).map(y => ({ n: y.n, nat: y.nat, me: y.u === u ? 1 : 0 })) });
  }

  // ---------------- dotazy ze hry ----------------
  const lbC = { t: 0, s: 0, a: [] };
  async function curBoard(s) { if (lbC.s === s && now() - lbC.t < 15e3 && lbC.t) return lbC.a; lbC.a = await board(s); lbC.s = s; lbC.t = now(); return lbC.a; }
  const head = () => { const s = seasonAt(now()), i = sInfo(s); return { season: i, now: now(), persist: !!ctx.persist, closed: i.t1 - now() < CLOSE ? 1 : 0, on: Q.size, live: M.size }; };
  async function api(name, d, ip) {
    const u = await who(d.tok), s = seasonAt(now());
    if (name === 'rklb') {
      const n = Math.floor(+d.s) || s; if (n < 1 || n > s) return { err: 'bad' };
      let a; if (n === s) a = await curBoard(s); else { const f = await lock(() => finalOf(n)); a = (f ? f.rows : []).map(x => ({ u: x[0], n: x[1], nat: x[2], r: x[3], w: x[4], g: x[5], p: x[6] })); }
      const i = u ? a.findIndex(x => x.u === u) : -1, row = (x, k) => ({ k: k + 1, n: x.n, nat: x.nat || '', r: x.r, w: x.w, g: x.g, p: x.p, ti: x.ti || '', me: u && x.u === u ? 1 : 0, pi: ctx.pi ? ctx.pi(x.u) : '' });
      return Object.assign(head(), { view: sInfo(n), fin: n < s ? 1 : 0, tot: a.length, rows: a.slice(0, 100).map(row), mine: i >= 100 ? row(a[i], i) : null, rank: i + 1 });
    }
    if (name === 'rkme' && d.n) { // veřejný profil jiného hráče
      const v = String(d.n).toLowerCase().slice(0, 16); if (!/^[a-z0-9_.\-]{3,16}$/.test(v)) return { err: 'bad' }; const p = await lock(() => getP(v)); if (!p) return { err: 'none' }; const a = await curBoard(s); return Object.assign(head(), { p: pub(p), rank: a.findIndex(x => x.u === v) + 1, tot: a.length });
    }
    if (!u) return Object.assign(head(), { err: 'auth' });
    if (name === 'rkev') return evApi(u, d, ip);
    if (name === 'rkme') {
      const p = await lock(() => getP(u, 1)), a = await curBoard(s), c = cool.get(u) || 0;
      return Object.assign(head(), { p: pub(p), rank: a.findIndex(x => x.u === u) + 1, tot: a.length, ntc: p.ntc.slice(-6), last: p.h.length ? p.h[p.h.length - 1] : null, cool: Math.max(0, c - now()) });
    }
    if (name === 'rkack') { const id = Math.floor(+d.id) || 0; await lock(async () => { const p = await getP(u); if (p && p.ntc.some(x => x.id <= id)) { p.ntc = p.ntc.filter(x => x.id > id); await saveP(p); } }); return { ok: 1 }; }
    if (name === 'rkh') { const p = await lock(() => getP(u, 1)); return Object.assign(head(), { h: p.h.slice().reverse(), sh: p.sh.slice().reverse() }); }
    if (name === 'rkrace') { const id = String(d.id || ''); if (!/^[0-9a-f]{16}$/.test(id)) return { err: 'bad' }; const r = J(await KV.get('fu:rk:r:' + id)); if (!r) return { err: 'none' }; r.rows.forEach(x => { x.me = x.u === u ? 1 : 0; delete x.u; }); return { r }; }
    if (name === 'rkset') { return lock(async () => { const p = await getP(u, 1); if (typeof d.ti == 'string') { if (d.ti && !p.rw['ti_' + d.ti]) return { err: 'bad' }; p.ti = d.ti; } await saveP(p); const h = await KV.hgetall('fu:rk:s:' + p.s), o = J(h[u]); if (o) { o.ti = p.ti; await KV.hset('fu:rk:s:' + p.s, u, JSON.stringify(o)); lbC.t = 0; } return { ok: 1, p: pub(p) }; }); }
    if (name === 'rkq') {
      const t = now(), op = d.op;
      if (op === 'cancel') { Q.delete(u); return { ok: 1, st: 'off' }; }
      const id = typeof d.id == 'string' ? d.id.slice(0, 48).replace(/[^\w@.\-]/g, '') : '', k = keyOf(d.k); if (!id || !k || id == 'srv') return { err: 'bad' };
      const mi = IN.get(u), m = mi && M.get(mi);
      if (m) { const p = [...m.pl.values()].find(x => x.u === u); if (p && p.id === id && p.k === k && !p.left && !p.miss) return Object.assign(head(), { st: 'm', id: m.id, room: 'rk-' + m.id, at: m.ev.rk.at, m: m.m, laps: m.laps, rain: m.rain, pl: m.ev.rk.pl }); if (op === 'poll' || p && !p.left) { if (p && op === 'join') { p.left = 1; if (m.st == 'race' && m.racers.includes(p)) out(m, p, 'quit'); } } }
      const c = cool.get(u) || 0; if (c > t) return Object.assign(head(), { err: 'cool', left: c - t });
      const h = head(); if (h.closed) return Object.assign(h, { err: 'closed' });
      let q = Q.get(u);
      if (op === 'join' || !q) {
        if (op !== 'join') return Object.assign(h, { st: 'off' });
        const p = await lock(() => getP(u, 1)); q = { u, id, k, ip, n: ctx.hide ? ctx.hide(p.n) : p.n, r: p.r, nat: /^[a-z]{2}$/.test(d.nat) ? d.nat : p.nat, ga: p.gn ? p.gs / p.gn : 0, liv: Object.keys(p.rw), t0: t, near: 1 }; Q.set(u, q);
      }
      q.id = id; q.k = k; q.seen = t; if (d.dv === 'm' || d.dv === 't' || d.dv === 'p') q.dv = d.dv; const w = t - q.t0, rg = range(w); return Object.assign(head(), { st: 'q', w, r: q.r, rg: rg > 1e6 ? 0 : Math.round(rg), near: q.near || 1 });
    }
    return { err: 'unknown' };
  }
  if (!ctx.manual) { setInterval(tick, 100).unref(); setInterval(match, 1000).unref(); setInterval(() => { evLoad(); try { evTick(); } catch (e) { console.error('závod', e.message); } }, 1000).unref(); setTimeout(() => boot().catch(e => console.error('ranked', e.message)), 1500).unref(); }
  setInterval(() => { const t = now(); for (const [u, c] of cool) if (c < t) cool.delete(u); }, 60e3).unref();
  return { api, isRk, gate, left, patch, tick, match, boot, evNext, evAdm, evTick, _: { Q, M, IN, deltas, getP, lock, seasonAt, league, geo, locate, cool, board, finalOf } };
};
