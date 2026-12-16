'use strict';

/* ------------------------------------------------------------------ */
/* state + refs                                                        */
/* ------------------------------------------------------------------ */
const $ = (s) => document.querySelector(s);
const audio = $('#audio');
const tracks = new Map();          // token -> payload
let queue = [];                    // ordered tokens (play order)
let currentToken = null;
let searchES = null;
let sources = [];

/* ------------------------------------------------------------------ */
/* sources / chips                                                     */
/* ------------------------------------------------------------------ */
async function loadSources() {
  sources = await fetch('/api/sources').then(r => r.json());
  const wrap = $('#chips');
  wrap.innerHTML = '';
  sources.forEach(src => {
    const chip = document.createElement('button');
    chip.type = 'button';
    chip.className = 'chip' + (src.default ? ' on' : '');
    chip.dataset.id = src.id;
    chip.innerHTML = `<span class="dot"></span>${src.label}`;
    chip.onclick = () => {
      chip.classList.toggle('on');
      if (!document.querySelectorAll('.chip.on').length) chip.classList.add('on');
      syncAllChip();
    };
    wrap.appendChild(chip);
  });
  const all = document.createElement('button');
  all.type = 'button';
  all.className = 'chip chip-all';
  all.id = 'chipAll';
  all.title = '一键开关全部源。全开会让一次搜索等到最慢的源，慢源建议单独开。';
  wrap.appendChild(all);
  syncAllChip();
  all.onclick = () => {
    const chips = [...document.querySelectorAll('.chip[data-id]')];
    const allOn = chips.every(c => c.classList.contains('on'));
    chips.forEach(c => {
      const src = sources.find(s => s.id === c.dataset.id);
      c.classList.toggle('on', allOn ? !!(src && src.default) : true);
    });
    if (!document.querySelectorAll('.chip.on').length) chips[0]?.classList.add('on');
    syncAllChip();
  };
}

function syncAllChip() {
  const btn = $('#chipAll');
  if (!btn) return;
  const chips = [...document.querySelectorAll('.chip[data-id]')];
  const allOn = chips.length > 0 && chips.every(c => c.classList.contains('on'));
  btn.textContent = allOn ? '↺ 只留默认' : `＋ 全选 ${chips.length} 源`;
}
function activeSources() {
  return [...document.querySelectorAll('.chip.on')].map(c => c.dataset.id);
}

/* ------------------------------------------------------------------ */
/* search (real-time SSE stream, pausable)                             */
/* ------------------------------------------------------------------ */
let searching = false;      // 搜索进行中
let searchSid = null;       // 本次搜索的会话号，用于通知后端停止
let searchCount = 0;
let searchQuery = '';

$('#searchForm').addEventListener('submit', (e) => {
  e.preventDefault();
  if (searching) {
    // 关键词没变 → 暂停；换了关键词 → 停掉旧的重新搜
    if ($('#searchInput').value.trim() === searchQuery) { pauseSearch(); return; }
    abortSearch();
  }
  runSearch();
});

function setSearchBtn(busy) {
  const btn = $('#searchBtn');
  btn.textContent = busy ? '暂停' : '搜索';
  btn.classList.toggle('pausing', busy);
  btn.disabled = false;
  btn.title = busy ? '停止本次搜索，已出的结果保留' : '搜索（回车）';
}

/* 只断开流、不提示，用于换关键词时让路 */
function abortSearch() {
  if (searchES) { searchES.close(); searchES = null; }
  const sid = searchSid;
  searchSid = null;
  searching = false;
  if (sid) fetch(`/api/search/cancel?sid=${encodeURIComponent(sid)}`, { method: 'POST' }).catch(() => {});
}

/* 用户主动点「暂停」：保留已出的结果，立刻停掉后端轮询 */
function pauseSearch() {
  if (!searching) return;
  abortSearch();
  setSearchBtn(false);
  if (searchCount === 0) {
    setStatus(false, '');
    $('#resultsHead').hidden = true;
    $('#placeholder').hidden = false;
    $('#phTitle').textContent = '搜索已暂停';
    $('#phText').textContent = '再次点搜索或换关键词重新开始。';
    updateWallMode();
  } else {
    setStatus(false, `已暂停，共 ${searchCount} 首 · 按全网热度排序`);
  }
}

function runSearch() {
  const q = $('#searchInput').value.trim();
  if (!q) return;
  abortSearch();

  tracks.clear(); queue = [];
  seenRowKeys.clear();
  favPlaying = false;
  $('#results').innerHTML = '';
  $('#placeholder').hidden = true;
  $('#placeholder').classList.remove('wall-mode');
  $('#resultsHead').hidden = false;

  const srcs = activeSources();
  const pending = new Set(srcs);
  let count = 0;
  let finished = false;
  searchCount = 0;
  searchQuery = q;
  searching = true;
  searchSid = 's' + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
  setSearchBtn(true);
  setStatus(true, '搜索中…');

  const url = `/api/search?q=${encodeURIComponent(q)}&sources=${srcs.join(',')}&sid=${searchSid}`;
  const es = new EventSource(url);
  searchES = es;

  es.addEventListener('result', (ev) => {
    const t = JSON.parse(ev.data);
    tracks.set(t.token, t);
    if (!addRow(t)) { tracks.delete(t.token); return; }   // 同源重复条目直接丢掉
    queue.push(t.token);
    count++;
    searchCount = count;
    setStatus(true, `已找到 ${count} 首…`);
  });
  es.addEventListener('source_start', () => {});
  es.addEventListener('source_done', (ev) => {
    const d = JSON.parse(ev.data);
    pending.delete(d.source);
  });
  es.addEventListener('source_error', (ev) => {
    const d = JSON.parse(ev.data);
    pending.delete(d.source);
  });
  es.addEventListener('done', () => {
    finished = true;
    es.close(); searchES = null;
    searching = false;
    searchSid = null;
    setSearchBtn(false);
    if (count === 0) {
      $('#resultsHead').hidden = true;
      $('#placeholder').hidden = false;
      $('#phTitle').textContent = '没有找到结果';
      $('#phText').textContent = '换个关键词，或在上方启用更多音乐源。';
      setStatus(false, '');
      updateWallMode();
    } else {
      setStatus(false, `共 ${count} 首 · 按全网热度排序`);
    }
  });
  es.onerror = () => {
    if (finished) return;
    es.close(); searchES = null;
    searching = false;
    searchSid = null;
    setSearchBtn(false);
    setStatus(false, count ? `共 ${count} 首 · 按全网热度排序` : '');
    if (count === 0) toast('搜索连接中断，请重试');
  };
}

function setStatus(busy, text) {
  const el = $('#searchStatus');
  el.innerHTML = (busy ? '<span class="spin"></span>' : '') + (text || '');
}

/* ------------------------------------------------------------------ */
/* result rows                                                         */
/* ------------------------------------------------------------------ */
const seenRowKeys = new Set();     // 同一源里重复的条目只留一条
const rowKeyOf = (t) => (t.dedupe_key
  ? `${t.source}|id:${t.dedupe_key}`
  : [t.source, t.song_name, t.singers, t.file_size].join('|').toLowerCase());

function addRow(t) {
  const rowKey = rowKeyOf(t);
  if (seenRowKeys.has(rowKey)) return false;
  seenRowKeys.add(rowKey);
  const li = document.createElement('li');
  li.className = 'row';
  li.dataset.token = t.token;
  const cover = t.cover_url
    ? `<img src="/api/cover/${t.token}" loading="lazy" onerror="this.style.display='none';this.nextElementSibling.style.display='block'"><img class="ph" style="display:none" src="${letterCover(t.song_name)}" alt="">`
    : `<img class="ph" src="${letterCover(t.song_name)}" alt="">`;
  li.innerHTML = `
    <div class="r-cover">
      ${cover}
      <span class="eq"><i></i><i></i><i></i></span>
    </div>
    <div class="r-title">
      <div class="name">${esc(t.song_name)}</div>
      <div class="artist">${esc(t.singers)}<span class="r-hot"></span></div>
    </div>
    <div class="r-album">${esc(t.album) || '—'}</div>
    <div class="r-dur">${esc(t.duration) || '—'}</div>
    <div class="r-size ${t.lossless ? 'lossless' : ''}">${esc(t.file_size) || '—'}</div>
    <div class="r-src"><span class="tag">${esc(t.source)}</span></div>
    <div class="r-act">
      <button class="a-fav" title="喜欢 / 收藏">${ICON_HEART}</button>
      <button class="a-play" title="播放">${ICON_PLAY}</button>
      <button class="a-dl" title="下载">${ICON_DL}</button>
    </div>`;
  li.querySelector('.a-play').onclick = (e) => { e.stopPropagation(); play(t.token); };
  li.querySelector('.a-dl').onclick = (e) => { e.stopPropagation(); startDownload(t.token, e.currentTarget); };
  li.querySelector('.a-fav').onclick = (e) => { e.stopPropagation(); toggleFavorite(t); };
  // 点整行就播放（手机上点一次即播，不用瞄准那个小三角）
  li.onclick = (e) => {
    if (e.target.closest('button')) return;      // 收藏 / 播放 / 下载按钮自己处理
    if (currentToken === t.token) {              // 就是这首：不重头开始，暂停中则继续
      if (audio.paused) audio.play();
      return;
    }
    play(t.token);
  };
  syncRowFav(li, t);
  $('#results').appendChild(li);
  li.classList.add('fresh');                       // 只有新来的行才播入场动画
  li.addEventListener('animationend', () => li.classList.remove('fresh'), { once: true });
  rowSeq.set(t.token, seqCounter++);
  sortResults(t.token);
  return true;
}

/* ------------------------------------------------------------------ */
/* 全网热度排序                                                         */
/* 规则：平台自己给的播放/下载/收藏量取对数 → 同一首歌被多少个源都搜到   */
/* 再加权（多一个源 +1.5），两者相加后从高到低排。                      */
/* ------------------------------------------------------------------ */
const HOT_WEIGHT = { play: 1, download: 1.15, collect: 0.6 };
const HOT_KIND_LABEL = { play: '播放', download: '下载', collect: '收藏' };
let seqCounter = 0;
const rowSeq = new Map();          // token -> 到达顺序（同分时保持稳定）

const normSongKey = (t) => String(t.song_name || '').toLowerCase().replace(/[\s\-_·]/g, '')
  + '|' + String(t.singers || '').split(/[,，&、\/]/)[0].toLowerCase().replace(/\s/g, '');

function fmtHot(n) {
  if (n >= 1e8) return (n / 1e8).toFixed(1).replace(/\.0$/, '') + '亿';
  if (n >= 1e4) return (n / 1e4).toFixed(1).replace(/\.0$/, '') + '万';
  return String(n);
}

function hotScore(t) {
  if (!t.hot) return 0;
  return (HOT_WEIGHT[t.hot_kind] || 1) * Math.log10(1 + t.hot);
}

function sortResults(keepFreshToken) {
  const list = [...tracks.values()];
  if (!list.length) return;

  const platforms = new Map();     // 同一首歌出现在几个源
  list.forEach(t => {
    const k = normSongKey(t);
    if (!platforms.has(k)) platforms.set(k, new Set());
    platforms.get(k).add(t.source);
  });

  const score = new Map();
  list.forEach(t => {
    const cross = (platforms.get(normSongKey(t)).size || 1) - 1;
    score.set(t.token, hotScore(t) + 1.5 * cross);
  });

  const order = list.slice().sort((a, b) =>
    (score.get(b.token) - score.get(a.token)) || (rowSeq.get(a.token) - rowSeq.get(b.token)));

  const ul = $('#results');
  const onScreen = [...ul.children].map(li => li.dataset.token);
  const inPlace = onScreen.length === order.length
    && order.every((t, i) => t.token === onScreen[i]);

  const badged = new Set();
  const paint = (t) => {
    const li = ul.querySelector(`li[data-token="${t.token}"]`);
    if (!li) return;
    const badge = li.querySelector('.r-hot');
    if (badge) {
      const cross = (platforms.get(normSongKey(t)).size || 1) - 1;
      const bits = [];
      if (t.hot) bits.push(`🔥 ${fmtHot(t.hot)}${HOT_KIND_LABEL[t.hot_kind] || ''}`);
      if (cross > 0) bits.push(`${cross + 1} 源都有`);
      badge.textContent = bits.join(' · ');
      badge.hidden = bits.length === 0;
    }
  };

  if (inPlace) {
    order.forEach(paint);            // 顺序没变就只更新热度徽标，不动 DOM，避免闪动
  } else {
    ul.querySelectorAll('.row.fresh').forEach(li => {
      if (li.dataset.token !== keepFreshToken) li.classList.remove('fresh');
    });
    order.forEach(t => {
      const li = ul.querySelector(`li[data-token="${t.token}"]`);
      if (!li) return;
      ul.appendChild(li);            // appendChild 会把已有节点移到末尾 = 按序重排
      paint(t);
    });
  }
  queue = order.map(t => t.token);
}

const ICON_PLAY = `<svg viewBox="0 0 24 24" width="16" height="16"><path d="M8 5v14l11-7z" fill="currentColor"/></svg>`;
const ICON_HEART = `<svg viewBox="0 0 24 24" width="16" height="16"><path d="M12 20.3l-1.5-1.35C5.6 14.5 2.7 11.9 2.7 8.8c0-2.4 1.9-4.3 4.3-4.3 1.4 0 2.7.65 3.5 1.7l.5.63.5-.63c.8-1.05 2.1-1.7 3.5-1.7 2.4 0 4.3 1.9 4.3 4.3 0 3.1-2.9 5.7-7.8 10.15L12 20.3z" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linejoin="round"/></svg>`;
const ICON_DL = `<svg viewBox="0 0 24 24" width="16" height="16"><path d="M12 3v10m0 0l-4-4m4 4l4-4M5 19h14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
const esc = (s) => (s || '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

/* ------------------------------------------------------------------ */
/* playback + Web Audio visualizer                                     */
/* ------------------------------------------------------------------ */
let audioCtx = null, analyser = null, srcNode = null, vizData = null, vizRAF = null;

function ensureAudioGraph() {
  if (audioCtx) return;
  const AC = window.AudioContext || window.webkitAudioContext;
  audioCtx = new AC();
  srcNode = audioCtx.createMediaElementSource(audio);
  analyser = audioCtx.createAnalyser();
  analyser.fftSize = 128;
  analyser.smoothingTimeConstant = 0.8;
  srcNode.connect(analyser);
  analyser.connect(audioCtx.destination);
  vizData = new Uint8Array(analyser.frequencyBinCount);
  drawViz();
}

/* 封面：先铺歌名配色的字母图，真封面加载成功再替换（播放条 / 播放页共用一套）
   bust=true 时加时间戳，绕过浏览器旧缓存（本地文件后来才补到封面时用） */
function paintCover(el, token, t, bust) {
  if (!el || !t) return;
  const letter = `<img src="${letterCover(t.song_name)}" alt="">`;
  el.innerHTML = letter;
  if (!t.cover_url) return;
  const img = new Image();
  img.onload = () => { el.innerHTML = ''; el.appendChild(img); };
  img.onerror = () => { el.innerHTML = letter; };
  img.src = `/api/cover/${token}${bust ? '?v=' + Date.now() : ''}`;
}

function play(token) {
  const t = tracks.get(token);
  if (!t) return;
  if (!t.favorite_id) favPlaying = false;
  currentToken = token;
  ensureAudioGraph();
  if (audioCtx.state === 'suspended') audioCtx.resume();

  audio.src = `/api/stream/${token}`;
  audio.play().catch(() => toast('无法播放该曲目'));

  // now-playing meta
  $('#player').dataset.empty = 'false';
  $('#npTitle').textContent = t.song_name;
  $('#npArtist').textContent = t.singers;
  $('#lyrTitle').textContent = t.song_name;
  $('#lyrArtist').textContent = t.singers;
  paintCover($('#npCover'), token, t);
  paintCover($('#lyrCover'), token, t);

  document.querySelectorAll('.row.playing').forEach(r => r.classList.remove('playing'));
  const row = document.querySelector(`.row[data-token="${token}"]`);
  if (row) row.classList.add('playing');

  syncNowPlayingHeart();
  loadLyrics(token);
  ensureMeta(t);          // 本地文件：缺封面/歌词就去补一次
}

function step(dir) {
  if (favPlaying) {
    const n = favCursor + dir;
    if (n >= 0 && n < favs.length) { playFavoriteAt(n); return; }
  }
  if (!currentToken) return;
  const i = queue.indexOf(currentToken);
  const next = queue[i + dir];
  if (next) play(next);
}

$('#playBtn').onclick = () => {
  if (!currentToken) { if (queue.length) play(queue[0]); return; }
  if (audio.paused) { if (audioCtx?.state === 'suspended') audioCtx.resume(); audio.play(); }
  else audio.pause();
};
$('#prevBtn').onclick = () => step(-1);
$('#nextBtn').onclick = () => step(1);
audio.addEventListener('ended', () => step(1));
audio.addEventListener('play', () => syncPlayIcon(true));
audio.addEventListener('pause', () => syncPlayIcon(false));

function syncPlayIcon(playing) {
  $('.ic-play').style.display = playing ? 'none' : 'block';
  $('.ic-pause').style.display = playing ? 'block' : 'none';
}

/* time + seek */
audio.addEventListener('loadedmetadata', () => { $('#durTime').textContent = fmt(audio.duration); });
audio.addEventListener('timeupdate', () => {
  const d = audio.duration || 0, c = audio.currentTime || 0;
  $('#curTime').textContent = fmt(c);
  const p = d ? (c / d) * 100 : 0;
  $('#seekFill').style.width = p + '%';
  $('#seekKnob').style.left = p + '%';
  syncLyric(c);
});
function fmt(s) { if (!isFinite(s)) return '0:00'; s = Math.floor(s); return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`; }

dragControl($('#seekTrack'), (ratio) => { if (audio.duration) audio.currentTime = ratio * audio.duration; });
const volFill = $('#volFill');
audio.volume = 0.75;
dragControl($('#volTrack'), (ratio) => { audio.volume = ratio; volFill.style.width = (ratio * 100) + '%'; });

function dragControl(track, onSet) {
  const handle = (e) => {
    const rect = track.getBoundingClientRect();
    const x = (e.touches ? e.touches[0].clientX : e.clientX) - rect.left;
    onSet(Math.min(1, Math.max(0, x / rect.width)));
  };
  let dragging = false;
  const down = (e) => { dragging = true; handle(e); e.preventDefault(); };
  track.addEventListener('mousedown', down);
  track.addEventListener('touchstart', down, { passive: false });
  window.addEventListener('mousemove', (e) => dragging && handle(e));
  window.addEventListener('touchmove', (e) => dragging && handle(e), { passive: false });
  window.addEventListener('mouseup', () => dragging = false);
  window.addEventListener('touchend', () => dragging = false);
}

/* visualizer */
function drawViz() {
  const canvas = $('#viz'), ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.width = 220 * dpr, H = canvas.height = 44 * dpr;
  const render = () => {
    vizRAF = requestAnimationFrame(render);
    ctx.clearRect(0, 0, W, H);
    const bars = 40;
    let data;
    if (analyser && !audio.paused) { analyser.getByteFrequencyData(vizData); data = vizData; }
    const grad = ctx.createLinearGradient(0, 0, W, 0);
    grad.addColorStop(0, '#FFB46B'); grad.addColorStop(1, '#FF6B9D');
    ctx.fillStyle = grad;
    const gap = 2 * dpr, bw = (W - gap * (bars - 1)) / bars;
    for (let i = 0; i < bars; i++) {
      let v;
      if (data) { v = (data[Math.floor(i * data.length / bars)] / 255); }
      else { v = 0.06 + 0.04 * Math.abs(Math.sin(Date.now() / 600 + i)); }
      const bh = Math.max(2 * dpr, v * H);
      const x = i * (bw + gap), y = (H - bh) / 2;
      const r = Math.min(bw / 2, 2 * dpr);
      roundRect(ctx, x, y, bw, bh, r); ctx.fill();
    }
  };
  render();
}
function roundRect(ctx, x, y, w, h, r) {
  ctx.beginPath();
  ctx.moveTo(x + r, y);
  ctx.arcTo(x + w, y, x + w, y + h, r);
  ctx.arcTo(x + w, y + h, x, y + h, r);
  ctx.arcTo(x, y + h, x, y, r);
  ctx.arcTo(x, y, x + w, y, r);
  ctx.closePath();
}

/* ------------------------------------------------------------------ */
/* lyrics (synced LRC)                                                 */
/* ------------------------------------------------------------------ */
let lyricLines = [];   // {t, text}
let lyricActive = -1;

async function loadLyrics(token) {
  lyricLines = []; lyricActive = -1;
  const scroll = $('#lyricsScroll');
  scroll.innerHTML = '<div class="empty">加载歌词…</div>';
  try {
    const { lyric } = await fetch(`/api/lyric/${token}`).then(r => r.json());
    lyricLines = parseLRC(lyric);
    if (!lyricLines.length) { scroll.innerHTML = '<div class="empty">暂无歌词</div>'; return; }
    scroll.innerHTML = '';
    lyricLines.forEach((l, i) => {
      const d = document.createElement('div');
      d.className = 'lr'; d.dataset.i = i; d.textContent = l.text;
      d.onclick = () => { if (audio.duration) audio.currentTime = l.t; };
      scroll.appendChild(d);
    });
  } catch { scroll.innerHTML = '<div class="empty">暂无歌词</div>'; }
}
function parseLRC(text) {
  if (!text) return [];
  const out = [];
  for (const line of text.split('\n')) {
    const times = [...line.matchAll(/\[(\d{1,2}):(\d{2})(?:[.:](\d{1,3}))?\]/g)];
    const content = line.replace(/\[[^\]]*\]/g, '').trim();
    if (!content) continue;
    for (const m of times) {
      const t = (+m[1]) * 60 + (+m[2]) + (m[3] ? (+('0.' + m[3])) : 0);
      out.push({ t, text: content });
    }
  }
  return out.sort((a, b) => a.t - b.t);
}
function syncLyric(c) {
  if (!lyricLines.length) return;
  let idx = -1;
  for (let i = 0; i < lyricLines.length; i++) { if (lyricLines[i].t <= c + 0.2) idx = i; else break; }
  if (idx === lyricActive) return;
  lyricActive = idx;
  const scroll = $('#lyricsScroll');
  scroll.querySelectorAll('.lr.active').forEach(e => e.classList.remove('active'));
  const el = scroll.querySelector(`.lr[data-i="${idx}"]`);
  if (el) {
    el.classList.add('active');
    if ($('#lyricsPanel').classList.contains('open')) {
      const top = el.offsetTop - scroll.clientHeight / 2 + el.clientHeight / 2;
      scroll.scrollTo({ top, behavior: 'smooth' });
    }
  }
}
$('#lyricsToggle').onclick = () => toggleLyrics();
$('#lyricsClose').onclick = () => toggleLyrics(false);
// 点播放条上的封面 = 进播放页（大字封面 + 歌词）
$('#npCover').onclick = () => {
  if (!currentToken) { toast('先点一首歌'); return; }
  toggleLyrics();
};

function toggleLyrics(force) {
  const p = $('#lyricsPanel');
  const open = force === undefined ? !p.classList.contains('open') : !!force;
  p.classList.toggle('open', open);
  $('#lyricsToggle').classList.toggle('on', open);
  if (open) $('#dlDrawer').classList.remove('open');
}

/* ------------------------------------------------------------------ */
/* downloads                                                           */
/* ------------------------------------------------------------------ */
let dlCount = 0;
const fab = document.createElement('button');
fab.className = 'dl-fab'; fab.title = '下载列表';
fab.innerHTML = `${ICON_DL}<span class="badge">0</span>`;
fab.onclick = () => {
  const open = $('#dlDrawer').classList.toggle('open');
  $('#lyricsPanel').classList.remove('open');
  if (open) loadDownloadHistory();
};
document.body.appendChild(fab);
$('#dlClose').onclick = () => $('#dlDrawer').classList.remove('open');

async function startDownload(token, btn) {
  const t = tracks.get(token);
  if (!t) return;
  if (btn) btn.classList.add('busy');
  try {
    const res = await fetch('/api/download', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ token })
    }).then(r => r.json());
    if (res.error) { toast(res.error); if (btn) btn.classList.remove('busy'); return; }
    const item = addDlItem(t);
    trackDownload(res.download_id, item, btn);
  } catch {
    toast('下载启动失败'); if (btn) btn.classList.remove('busy');
  }
}

function addDlItem(t) {
  const list = $('#dlList');
  const empty = list.querySelector('.dl-empty'); if (empty) empty.remove();
  const li = document.createElement('li');
  li.className = 'dl-item';
  li.innerHTML = `
    <div class="dl-name">${esc(t.song_name)} · ${esc(t.singers)}</div>
    <div class="dl-bar"><i></i></div>
    <div class="dl-stat"><span class="prog">准备中…</span><span class="s"></span></div>`;
  list.prepend(li);
  dlCount++; fab.classList.add('has'); fab.querySelector('.badge').textContent = dlCount;
  return li;
}

function trackDownload(id, item, btn) {
  const es = new EventSource(`/api/download/${id}/progress`);
  es.addEventListener('progress', (ev) => {
    const d = JSON.parse(ev.data);
    const bar = item.querySelector('.dl-bar i');
    const prog = item.querySelector('.prog');
    const s = item.querySelector('.s');
    if (d.status === 'error') {
      item.classList.add('error'); prog.textContent = '失败';
      s.textContent = (d.message || '').slice(0, 24);
      es.close(); if (btn) btn.classList.remove('busy'); return;
    }
    const total = d.total || 0, done = d.downloaded || 0;
    const pct = total ? Math.min(100, done / total * 100) : 0;
    bar.style.width = (total ? pct : 8) + '%';
    prog.textContent = mb(done) + (total ? ' / ' + mb(total) : '');
    if (d.status === 'downloading' && d.speed) s.textContent = mb(d.speed) + '/s';
    if (d.status === 'done') {
      item.classList.add('done');
      bar.style.width = '100%';
      prog.textContent = mb(d.total || done);
      s.textContent = '完成';
      const a = document.createElement('a');
      a.className = 'dl-save'; a.href = `/api/file/${id}`; a.textContent = '↓ 保存到本地';
      a.setAttribute('download', '');
      item.appendChild(a);
      es.close(); if (btn) btn.classList.remove('busy');
      toast('下载完成：' + (d.name || ''));
      loadDownloadHistory();
    }
  });
  es.onerror = () => { es.close(); if (btn) btn.classList.remove('busy'); };
}
/* 本地文件常常没有内嵌封面：先给一张按歌名着色的字母图，等在线补齐后再换成真封面 */
function letterCover(name) {
  const text = String(name || '♪').trim();
  const ch = text ? text.slice(0, 1).toUpperCase() : '♪';
  let h = 0;
  for (const c of text) h = (h * 31 + c.codePointAt(0)) % 360;
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="76" height="76">`
    + `<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">`
    + `<stop offset="0" stop-color="hsl(${h} 42% 34%)"/><stop offset="1" stop-color="hsl(${(h + 40) % 360} 38% 22%)"/>`
    + `</linearGradient></defs>`
    + `<rect width="76" height="76" rx="14" fill="url(#g)"/>`
    + `<text x="38" y="40" text-anchor="middle" dominant-baseline="middle" `
    + `font-family="system-ui,-apple-system,sans-serif" font-size="32" font-weight="600" `
    + `fill="hsl(${h} 70% 84%)">${esc(ch)}</text></svg>`;
  return 'data:image/svg+xml,' + encodeURIComponent(svg);
}

/* 本地歌曲缺封面/歌词时，向服务端问一次（没缓存会后台去咪咕查） */
async function ensureMeta(t) {
  if (!t || !t.local) return;
  const url = `/api/meta?name=${encodeURIComponent(t.song_name)}&artist=${encodeURIComponent(t.singers)}`;
  for (let i = 0; i < 12; i++) {
    let m = null;
    try { m = await fetch(url).then(r => r.json()); } catch { }
    if (m && m.ready) {
      if (m.cover) {
        if (currentToken === t.token) {
          t.cover_url = t.cover_url || '/local';
          paintCover($('#npCover'), t.token, t, true);
          paintCover($('#lyrCover'), t.token, t, true);
        }
        loadDownloadHistory();
        if (typeof loadFavorites === 'function') loadFavorites();
      }
      if (m.lyric && currentToken === t.token) loadLyrics(t.token);
      return;
    }
    await new Promise(r => setTimeout(r, 2000));
  }
}

function mb(b) { return (b / 1048576).toFixed(1) + 'MB'; }

/* ---------- download history (persisted on the server) ---------- */
let dlHistory = [];

async function loadDownloadHistory() {
  try {
    const data = await fetch('/api/downloads/history').then(r => r.json());
    dlHistory = data.items || [];
    renderDownloadHistory(data.folder || '', data.total_size || 0);
  } catch { }
}

function fmtWhen(ts) {
  if (!ts) return '';
  const d = new Date(ts * 1000), now = new Date();
  const hm = String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0');
  if (d.toDateString() === now.toDateString()) return '今天 ' + hm;
  const y = new Date(now.getTime() - 86400000);
  if (d.toDateString() === y.toDateString()) return '昨天 ' + hm;
  return `${d.getMonth() + 1}月${d.getDate()}日 ${hm}`;
}

function renderDownloadHistory(folder, totalSize) {
  const list = $('#dlHistList');
  $('#dlHistCount').textContent = dlHistory.length;
  $('#dlHistClear').hidden = dlHistory.length === 0;
  $('#dlHistFolder').textContent = dlHistory.length
    ? `存到 ${folder} · 历史文件共 ${mb(totalSize)}`
    : '';
  list.innerHTML = '';
  if (!dlHistory.length) {
    list.innerHTML = '<li class="dl-hist-empty">还没有下载记录</li>';
    return;
  }
  dlHistory.forEach(h => {
    const li = document.createElement('li');
    li.className = 'dh-item' + (h.exists ? '' : ' gone');
    li.innerHTML = `
      <div class="dh-cover">
        <img src="${h.has_cover ? `/api/downloads/history/${h.id}/cover` : letterCover(h.song_name)}"
             loading="lazy" onerror="this.parentNode.classList.add('noart'); this.remove()">
      </div>
      <div class="dh-main">
        <div class="dh-name">${esc(h.song_name)} · ${esc(h.singers)}</div>
        <div class="dh-meta">
          ${h.source ? `<span class="tag">${esc(h.source)}</span>` : ''}
          ${h.ext ? `<span class="dh-ext">${esc(h.ext.toUpperCase())}</span>` : ''}
          <span class="dh-size">${h.exists ? mb(h.size) : '文件已不在'}</span>
          <span class="dh-time">${fmtWhen(h.finished_at)}</span>
        </div>
      </div>
      <div class="dh-act">
        <button class="dh-btn dh-fav${h.favorite_id ? ' on' : ''}" data-act="fav"
          title="${h.favorite_id ? '取消收藏' : '加入我的收藏'}">${h.favorite_id ? '♥' : '♡'}</button>
        <button class="dh-btn" data-act="play" title="在播放器里播放">▶</button>
        <button class="dh-btn" data-act="reveal" title="在文件夹中显示">▣</button>
        <button class="dh-btn" data-act="del" title="从历史里删掉这条（不删文件）">✕</button>
      </div>`;
    li.querySelectorAll('.dh-btn').forEach(btn => {
      btn.onclick = (e) => { e.stopPropagation(); histAction(h, btn.dataset.act); };
    });
    // 点整条也在播放器里放（手机上不用去戳那个小 ▶）
    li.onclick = (e) => {
      if (e.target.closest('button')) return;
      histAction(h, 'play');
    };
    list.appendChild(li);
  });
}

async function histAction(h, act) {
  if (act === 'del') {
    try { await fetch(`/api/downloads/history/${h.id}`, { method: 'DELETE' }); } catch { }
    loadDownloadHistory();
    return;
  }
  if (act === 'fav') {
    if (h.favorite_id) {
      try { await fetch(`/api/favorites/${h.favorite_id}`, { method: 'DELETE' }); } catch { }
      toast('已取消收藏');
    } else {
      let res = {};
      try {
        res = await fetch(`/api/downloads/history/${h.id}/favorite`, { method: 'POST' })
          .then(r => r.json());
      } catch { }
      if (res.error) { toast(res.error); return; }
      toast(res.already ? '早就在收藏里了' : '已加入我的收藏');
    }
    loadFavorites();                 // 顶部计数 + 收藏墙同步
    loadDownloadHistory();           // 重新渲染这条的 ♥ 状态
    return;
  }
  if (act === 'play') {              // 在软件内播放：注册成本地曲目再交给播放器
    let res = {};
    try {
      res = await fetch(`/api/downloads/history/${h.id}/play`, { method: 'POST' })
        .then(r => r.json());
    } catch { }
    if (res.error) { toast(res.error); return; }
    tracks.set(res.token, res);
    play(res.token);
    if (window.matchMedia('(max-width:560px)').matches) $('#dlDrawer').classList.remove('open');  // 手机上收起抽屉，直接看播放条
    return;
  }
  let res = {};
  try {
    res = await fetch(`/api/downloads/history/${h.id}/${act}`, { method: 'POST' }).then(r => r.json());
  } catch { }
  if (res.error) toast(res.error);
}

$('#dlHistClear').onclick = async () => {
  if (!window.confirm('清空下载历史？只删记录，D 盘里的文件不受影响。')) return;
  try { await fetch('/api/downloads/history', { method: 'DELETE' }); } catch { }
  loadDownloadHistory();
};

/* ------------------------------------------------------------------ */
/* favorites (喜欢 / 收藏)                                              */
/* ------------------------------------------------------------------ */
let favs = [];               // public favorite records, newest first
let favByKey = new Map();    // "source|name|singers" -> record
let favPlaying = false;      // currently walking through the favorites wall
let favCursor = -1;

const favKey = (o) => [o.source, o.song_name, o.singers].join('|').toLowerCase();

async function loadFavorites() {
  let data = { items: [] };
  try { data = await fetch('/api/favorites').then(r => r.json()); } catch { }
  favs = data.items || [];
  favByKey = new Map(favs.map(f => [favKey(f), f]));
  renderWall();
  syncAllHearts();
}

function setFavCounts(n) {
  $('#favEntryCount').textContent = n;
  $('#favCount').textContent = n + ' 首';
  $('#favEntry').classList.toggle('has', n > 0);
}

function renderWall() {
  const grid = $('#favGrid'), empty = $('#favEmpty');
  setFavCounts(favs.length);
  $('#favPlayAll').hidden = favs.length === 0;
  $('#favNote').hidden = favs.length === 0;
  if (!favs.length) { grid.innerHTML = ''; empty.hidden = false; updateWallMode(); return; }
  empty.hidden = true;
  grid.innerHTML = '';
  favs.forEach((f, i) => {
    const card = document.createElement('button');
    card.type = 'button';
    card.className = 'fav-card';
    card.dataset.id = f.id;
    card.innerHTML = `
      <div class="fav-cover">
        ${f.has_cover
        ? `<img src="/api/favorites/${f.id}/cover" loading="lazy" onerror="this.remove()">`
        : `<img class="fav-letter" src="${letterCover(f.song_name)}" alt="">`}
        <span class="fav-ph">♪</span>
      </div>
      <div class="fav-meta">
        <div class="fav-name">${esc(f.song_name)}</div>
        <div class="fav-artist">${esc(f.singers)}</div>
        <div class="fav-tag"><span class="tag">${esc(f.source)}</span>${f.ext ? `<span class="fav-ext">${esc(String(f.ext).toUpperCase())}</span>` : ''}</div>
      </div>
      <span class="fav-del" title="取消收藏">✕</span>`;
    card.onclick = (e) => {
      if (e.target.closest('.fav-del')) return;
      if (Date.now() < suppressClickUntil) return;   // 刚拖动过，别误触播放
      playFavoriteAt(i);
    };
    card.querySelector('.fav-del').onclick = (e) => { e.stopPropagation(); removeFavorite(f.id); };

    // 拖动排序：鼠标直接拖，手指长按 0.22 秒再拖（iOS Safari 不支持 HTML5 drag，只能走指针事件）
    attachReorder(card, i);
    // ↑↓ 作为拖不动的兜底（键盘也能调）
    card.onkeydown = (e) => {
      if (e.key !== 'ArrowUp' && e.key !== 'ArrowDown') return;
      e.preventDefault();
      moveFavorite(i, i + (e.key === 'ArrowUp' ? -1 : 1));
    };
    grid.appendChild(card);
  });
  updateWallMode();
}

let dragFrom = null;
let suppressClickUntil = 0;

/* 指针拖拽排序：鼠标移动 8px 起拖；触摸需要长按 220ms，避免和页面滚动打架 */
function attachReorder(card, index) {
  let press = null, holdTimer = null;

  card.dataset.index = String(index);

  const beginDrag = () => {
    if (!press || press.moved) return;
    press.moved = true;
    card.classList.add('dragging');
  };

  card.addEventListener('pointerdown', (e) => {
    if (e.target.closest('.fav-del')) return;
    press = { x: e.clientX, y: e.clientY, moved: false, pointerId: e.pointerId };
    if (e.pointerType === 'touch' || e.pointerType === 'pen') {
      holdTimer = setTimeout(() => {
        beginDrag();
        if (press && card.setPointerCapture) {
          try { card.setPointerCapture(press.pointerId); } catch (_) { }
        }
      }, 220);
    }
  });

  card.addEventListener('pointermove', (e) => {
    if (!press) return;
    const dist = Math.abs(e.clientX - press.x) + Math.abs(e.clientY - press.y);
    if (!press.moved) {
      if (e.pointerType === 'mouse' && dist > 8) {
        beginDrag();
        if (card.setPointerCapture) { try { card.setPointerCapture(e.pointerId); } catch (_) { } }
      } else if (dist > 12) {
        clearTimeout(holdTimer);            // 手指在滑动页面，不进入拖拽
      }
      if (!press.moved) return;
    }
    e.preventDefault();
    const target = document.elementFromPoint(e.clientX, e.clientY);
    const under = target && target.closest('.fav-card');
    clearDropMarks();
    if (under && under !== card) under.classList.add('drop-target');
  });

  const finish = (e) => {
    clearTimeout(holdTimer);
    holdTimer = null;
    if (press && press.moved) {
      const target = document.elementFromPoint(e.clientX, e.clientY);
      const under = target && target.closest('.fav-card');
      const to = under ? Number(under.dataset.index) : null;
      clearDropMarks();
      card.classList.remove('dragging');
      suppressClickUntil = Date.now() + 400;
      if (to !== null && !Number.isNaN(to) && to !== index) {
        moveFavorite(index, to);   // 内部会把新顺序写回服务端
      }
    } else {
      card.classList.remove('dragging');
      clearDropMarks();
    }
    press = null;
  };

  card.addEventListener('pointerup', finish);
  card.addEventListener('pointercancel', () => {
    clearTimeout(holdTimer);
    holdTimer = null;
    if (press) { card.classList.remove('dragging'); clearDropMarks(); }
    press = null;
  });
}
function clearDropMarks() {
  document.querySelectorAll('.fav-card.drop-target').forEach(c => c.classList.remove('drop-target'));
}

function moveFavorite(from, to) {
  if (to < 0 || to >= favs.length || from === to) return;
  const [moved] = favs.splice(from, 1);
  favs.splice(to, 0, moved);
  renderWall();
  fetch('/api/favorites/reorder', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ ids: favs.map(f => f.id) })
  }).catch(() => toast('排序没保存成功'));
}

function updateWallMode() {
  const ph = $('#placeholder');
  const onWall = !ph.hidden;
  ph.classList.toggle('wall-mode', onWall && favs.length > 0);
}

async function toggleFavorite(t) {
  const existing = favByKey.get(favKey(t));
  try {
    if (existing) {
      await fetch('/api/favorites/' + existing.id, { method: 'DELETE' });
      toast('已取消收藏');
    } else {
      const res = await fetch('/api/favorites', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ token: t.token })
      }).then(r => r.json());
      if (res.error) { toast(res.error); return; }
      toast(res.already ? '已经在收藏里了' : '已收进「我喜欢的音乐」♥');
    }
    await loadFavorites();
  } catch { toast('操作失败，请重试'); }
}

async function removeFavorite(id) {
  try {
    await fetch('/api/favorites/' + id, { method: 'DELETE' });
    toast('已取消收藏');
    await loadFavorites();
  } catch { toast('操作失败，请重试'); }
}

function syncRowFav(li, t) {
  const btn = li && li.querySelector('.a-fav');
  if (!btn) return;
  const on = favByKey.has(favKey(t));
  btn.classList.toggle('on', on);
  btn.title = on ? '取消喜欢' : '喜欢 / 收藏';
  li.classList.toggle('faved', on);
}

function syncAllHearts() {
  document.querySelectorAll('#results .row').forEach(li => {
    const t = tracks.get(li.dataset.token);
    if (t) syncRowFav(li, t);
  });
  syncNowPlayingHeart();
}

function syncNowPlayingHeart() {
  const t = currentToken ? tracks.get(currentToken) : null;
  const btn = $('#npFav');
  if (!btn) return;
  const on = !!(t && favByKey.has(favKey(t)));
  btn.classList.toggle('on', on);
  btn.textContent = on ? '♥' : '♡';
  btn.disabled = !t;
}

async function playFavoriteAt(i) {
  const f = favs[i];
  if (!f) return;
  const card = document.querySelector(`.fav-card[data-id="${f.id}"]`);
  if (card) card.classList.add('busy');
  try {
    const res = await fetch(`/api/favorites/${f.id}/play`, { method: 'POST' }).then(r => r.json());
    if (res.error) { toast(res.error); return; }
    favPlaying = true; favCursor = i;
    tracks.set(res.token, res);
    play(res.token);
  } catch { toast('这首歌暂时打不开，稍后再试'); }
  finally { if (card) card.classList.remove('busy'); }
}

function showWall() {
  if (searchES) { searchES.close(); searchES = null; }
  // 保留 tracks/queue/currentToken：搜索列表清空，但正在播放的歌与上一首/下一首不受影响
  $('#results').innerHTML = '';
  $('#resultsHead').hidden = true;
  $('#placeholder').hidden = false;
  $('#phTitle').textContent = '从一句歌词开始';
  $('#phText').textContent = '输入关键词，结果会随搜索逐条浮现 —— 不必等待整页加载。';
  setStatus(false, '');
  $('#searchBtn').disabled = false;
  renderWall();
  if (!favs.length) toast('还没有收藏，点结果行右侧的 ♥ 就能收藏');
  $('.results-wrap').scrollTop = 0;
}

$('#favEntry').onclick = showWall;
/* 顶部「桌面小组件」：把 Windows 上那块小面板叫出来（已经在就跑它自己的） */
$('#widgetEntry').onclick = async () => {
  const btn = $('#widgetEntry');
  btn.classList.add('busy');
  try {
    const res = await fetch('/api/widget/open', { method: 'POST' })
      .then(r => r.json());
    if (res.error) toast(res.error);
    else if (res.opened) toast('桌面小组件已打开，可以拖到任意位置');
    else if (res.already) toast('小组件已经在桌面上了');
    else toast('小组件没能打开，试试双击桌面的「声轨小组件」');
  } catch {
    toast('小组件没能打开，试试双击桌面的「声轨小组件」');
  } finally {
    btn.classList.remove('busy');
  }
};
$('#favPlayAll').onclick = () => { if (favs.length) playFavoriteAt(0); };
$('#npFav').onclick = () => {
  const t = currentToken ? tracks.get(currentToken) : null;
  if (t) toggleFavorite(t); else toast('先选一首歌');
};

/* ------------------------------------------------------------------ */
/* misc                                                                */
/* ------------------------------------------------------------------ */
let toastTimer = null;
function toast(msg) {
  const el = $('#toast'); el.textContent = msg; el.classList.add('show');
  clearTimeout(toastTimer); toastTimer = setTimeout(() => el.classList.remove('show'), 2600);
}
document.addEventListener('keydown', (e) => {
  if (e.target.tagName === 'INPUT') return;
  if (e.code === 'Space') { e.preventDefault(); $('#playBtn').click(); }
  if (e.code === 'ArrowRight' && e.altKey) step(1);
  if (e.code === 'ArrowLeft' && e.altKey) step(-1);
});

loadSources();
loadFavorites();

/* ------------------------------------------------------------------ */
/* 桌面小组件：每秒上报「在放什么」并接它的遥控指令                      */
/* 小组件不自己出声，它只是跟着网页这块播放器走                          */
/* ------------------------------------------------------------------ */
let playerCmdSeq = 0;
let reportBusy = false;

function activeLyricText() {
  const el = document.querySelector('#lyricsScroll .lr.active');
  if (el) return el.textContent.trim();
  // 还没高亮（刚开始放 / 一直暂停）时，按当前时间自己算一句
  if (!lyricLines || !lyricLines.length) return '';
  const c = (audio.currentTime || 0) + 0.2;
  let text = '';
  for (const l of lyricLines) { if (l.t <= c) text = l.text; else break; }
  return text || (lyricLines[0] ? lyricLines[0].text : '');
}

function sendPlayerState() {
  if (reportBusy) return;
  reportBusy = true;
  const t = currentToken ? tracks.get(currentToken) : null;
  const body = JSON.stringify({
    token: currentToken || '',
    title: t ? t.song_name : '',
    artist: t ? t.singers : '',
    playing: !audio.paused,
    pos: audio.currentTime || 0,
    dur: isFinite(audio.duration) ? audio.duration : 0,
    lyric: activeLyricText(),
    since: playerCmdSeq
  });
  fetch('/api/player/report', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body, cache: 'no-store'
  }).then(r => r.json()).then(res => {
    playerCmdSeq = res.seq || 0;
    if ((res.commands || []).length) {
      res.commands.forEach(runPlayerCommand);
      setTimeout(sendPlayerState, 120);     // 赶紧把新状态回给小组件
    }
  }).catch(() => { }).then(() => { reportBusy = false; });
}

function runPlayerCommand(c) {
  if (c.token && c.token !== currentToken) return;     // 不是当前这首就别动
  if (c.cmd === 'toggle') { if (audio.paused) audio.play().catch(() => { }); else audio.pause(); }
  else if (c.cmd === 'play') { audio.play().catch(() => { }); }
  else if (c.cmd === 'pause') { audio.pause(); }
  else if (c.cmd === 'next') { step(1); }
  else if (c.cmd === 'prev') { step(-1); }
  else if (c.cmd === 'seek') { if (isFinite(c.value)) audio.currentTime = c.value; }
  else if (c.cmd === 'open') { window.focus(); }
}

setInterval(sendPlayerState, 1000);
sendPlayerState();

/* PWA：注册离线壳层，让 iPhone「添加到主屏幕」后按应用启动 */
if ('serviceWorker' in navigator && location.protocol.startsWith('http')) {
  window.addEventListener('load', () => {
    navigator.serviceWorker.register('/static/sw.js').catch(() => {});
  });
}
