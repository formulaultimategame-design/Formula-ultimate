/* Formula Ultimate – offline cache */
const VER='fu-202612311622',FILES=['./','index.html','manifest.webmanifest','icon-192.png','icon-512.png','apple-touch-icon.png'];
self.addEventListener('install',e=>{e.waitUntil(caches.open(VER).then(c=>c.addAll(FILES)).then(()=>self.skipWaiting()))});
self.addEventListener('activate',e=>{e.waitUntil(caches.keys().then(ks=>Promise.all(ks.filter(k=>k!=VER).map(k=>caches.delete(k)))).then(()=>self.clients.claim()))});
self.addEventListener('fetch',e=>{const r=e.request;if(r.method!='GET')return;const u=new URL(r.url);if(u.origin!=location.origin||u.pathname=='/ev'||u.pathname=='/p'||u.pathname=='/health'||u.pathname.startsWith('/statistiky'))return;
if(r.mode=='navigate'){e.respondWith(new Promise(res=>{let done=0;const fb=()=>caches.match('index.html').then(m=>{if(m&&!done){done=1;res(m)}});const t=setTimeout(fb,4000);
fetch(r).then(x=>{clearTimeout(t);if(x.ok){const c=x.clone();caches.open(VER).then(ca=>ca.put('index.html',c))}if(!done){done=1;res(x)}}).catch(()=>{clearTimeout(t);caches.match('index.html').then(m=>{if(!done){done=1;res(m||Response.error())}})})}));return}
e.respondWith(caches.match(r).then(m=>m||fetch(r)))});
