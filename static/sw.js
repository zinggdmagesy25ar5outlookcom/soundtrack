/* 声轨 · 离线壳层缓存
   只缓存界面本身，接口一律走网络（搜索结果、音频流都不能缓存）。 */
const CACHE = 'soundtrack-shell-v1';
const SHELL = [
  '/',
  '/static/style.css',
  '/static/app.js',
  '/static/icon-180.png',
  '/static/icon-192.png',
  '/manifest.webmanifest'
];

self.addEventListener('install', (e) => {
  e.waitUntil(caches.open(CACHE).then((c) => c.addAll(SHELL)).then(() => self.skipWaiting()));
});

self.addEventListener('activate', (e) => {
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (e) => {
  const url = new URL(e.request.url);
  if (e.request.method !== 'GET' || url.origin !== self.location.origin) return;
  // 接口与音频流：直连，不缓存
  if (url.pathname.startsWith('/api/')) return;

  e.respondWith(
    fetch(e.request)
      .then((resp) => {
        if (resp && resp.ok && (url.pathname === '/' || url.pathname.startsWith('/static/'))) {
          const copy = resp.clone();
          caches.open(CACHE).then((c) => c.put(e.request, copy));
        }
        return resp;
      })
      .catch(() => caches.match(e.request).then((hit) => hit || caches.match('/')))
  );
});
