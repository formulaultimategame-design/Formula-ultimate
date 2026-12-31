'use strict';
// Statistiky webu hry: anonymní počty podle dne. Neukládá se IP adresa, jméno, cookie ani nic jiného o návštěvníkovi.
// Jeden hash fu:web, pole:  2026-12-29|v = počet za den,  m|v|t = od začátku podle zařízení,  s|v|yt = od začátku podle zdroje,  a|q|yt = odpovědi na otázku, jak hru našli
const EV = ['v', 'p', 'b', 'y', 'g', 'f', 'd', 'q'];             // v návštěva webu, p kliknutí na Hrát, b spuštění hry, y YouTube, g galerie, f odeslaná zpráva, d dřívější stažení hry, q odpověď na otázku Jak jsi našel tuhle hru
const DEV = ['p', 't'];                                          // počítač, telefon nebo tablet
const SRC = ['x', 'yt', 'tt', 'ig', 'dc', 'g', 'o'];             // přímo, YouTube, TikTok, Instagram, Discord, vyhledávač, jiný web
const ANS = ['yt', 'ig', 'tt', 'fr', 'g', 'o', 'n'];              // YouTube, Instagram, TikTok, kamarád, vyhledávač, jinde, přeskočeno
const KEY = 'fu:web', LUA = "for i=1,#ARGV,2 do redis.call('HINCRBY',KEYS[1],ARGV[i],ARGV[i+1]) end return 1";
const fmt = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Europe/Prague' });
module.exports = ({ KV, redis, rate, wait = 20e3 }) => {
  const day = () => fmt.format(new Date());
  let buf = new Map(), timer = null, run = Promise.resolve();
  const add = (k, n = 1) => buf.set(k, (buf.get(k) || 0) + n);
  const later = () => { if (!timer) timer = setTimeout(() => { timer = null; flush().catch(() => {}); }, wait); };
  // Počty se sbírají v paměti a do databáze jdou najednou jedním příkazem, ať se nevyčerpá bezplatný limit databáze.
  function flush() {
    return run = run.catch(() => {}).then(async () => {
      if (!buf.size) return; const b = buf; buf = new Map();
      try {
        if (redis) await redis(['EVAL', LUA, 1, KEY, ...[...b].flat()]);
        else { const a = await KV.hgetall(KEY); for (const [k, n] of b) await KV.hset(KEY, k, (+a[k] || 0) + n); }
      } catch (e) { for (const [k, n] of b) add(k, n); later(); throw e; }
    });
  }
  function count(d, ip) {
    if (!EV.includes(d.e)) return { err: 'bad' };
    if (rate('web|' + ip, 60, 60e3)) return { err: 'rate' };
    if (d.e === 'q') { if (!ANS.includes(d.a)) return { err: 'bad' }; add('a|q|' + d.a); if (d.a === 'n') { later(); return { ok: 1 }; } }
    add(day() + '|' + d.e); add('m|' + d.e + '|' + (DEV.includes(d.m) ? d.m : 'p')); add('s|' + d.e + '|' + (SRC.includes(d.s) ? d.s : 'o'));
    later(); return { ok: 1 };
  }
  async function get() {
    try { await flush(); } catch (e) { console.error('statistiky webu', e.message); }
    const a = await KV.hgetall(KEY), o = { today: day(), d: {}, m: {}, s: {}, a: {} };
    for (const k of Object.keys(a)) {
      const p = k.split('|'), n = +a[k] || 0;
      if (p.length === 2 && EV.includes(p[1])) (o.d[p[0]] = o.d[p[0]] || {})[p[1]] = n;
      else if (p.length === 3 && (p[0] === 'm' || p[0] === 's' || p[0] === 'a')) (o[p[0]][p[1]] = o[p[0]][p[1]] || {})[p[2]] = n;
    }
    return o;
  }
  return { count, get, flush };
};
