'''
Function:
    A modern web-based music search / download / player powered by musicdl.

    The hard, slow part of musicdl is search: for every track it resolves the real
    audio URL (network round-trips), which is why a naive blocking call feels frozen.
    This server never blocks on that. It drives musicdl's per-result `_search` itself,
    watches the shared result list grow, and streams every track to the browser the
    instant it is resolved (Server-Sent Events). A per-source watchdog abandons any
    source that hangs, so one stuck platform can never freeze the whole UI.

Author:
    Built on top of CharlesPikachu/musicdl.
'''
import os
import re
import time
import uuid
import json
import queue
import hashlib
import subprocess
import threading
import requests
from types import SimpleNamespace
from flask import (Flask, request, Response, jsonify, send_from_directory,
                   send_file, stream_with_context)

from musicdl import musicdl

from soda_source import SODA

import mutagen


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------
HERE = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(HERE, 'static')


def _resolve_download_dir():
    '''Songs land in this machine's music folder by default. Override with the
    MUSICDL_DOWNLOAD_DIR env var; fall back to a local folder if that path is
    missing or not writable, so a download never fails just because of the path.'''
    candidates = [os.environ.get('MUSICDL_DOWNLOAD_DIR')]
    if os.name == 'nt':
        candidates.append(r'D:\音乐')
    candidates.append(os.path.join(HERE, 'downloads'))
    for path in candidates:
        if not path:
            continue
        try:
            os.makedirs(path, exist_ok=True)
            probe = os.path.join(path, '.write_test')
            with open(probe, 'w', encoding='utf-8') as fp:
                fp.write('ok')
            os.remove(probe)
            return os.path.abspath(path)
        except Exception:
            continue
    return os.path.abspath(os.path.join(HERE, 'downloads'))


DOWNLOAD_DIR = _resolve_download_dir()


def _lan_ips():
    '''本机在局域网里的 IPv4，用来告诉用户手机该连哪个地址。'''
    ips = []
    try:
        import socket
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(('223.5.5.5', 80))
        ips.append(s.getsockname()[0])
        s.close()
    except Exception:
        pass
    return ips

# All sources we expose. Every entry below was verified to resolve real audio
# streams from this machine. Migu + Gequbao + Bodian + Soda + Bilibili + FiveSing
# start enabled: the first four are fast and reliable (Bodian hands out FLAC),
# and the last two publish real play/download counters, which is what the
# "全网热度" ranking needs.
SUPPORTED_SOURCES = {
    'MiguMusicClient':     {'label': '咪咕音乐',   'short': 'Migu',       'default': True},
    'GequbaoMusicClient':  {'label': '歌曲宝',     'short': 'Gequbao',    'default': False},
    'NeteaseMusicClient':  {'label': '网易云音乐', 'short': 'Netease',    'default': False},
    'KuwoMusicClient':     {'label': '酷我音乐',   'short': 'Kuwo',       'default': False},
    'QQMusicClient':       {'label': 'QQ音乐',    'short': 'QQ',         'default': False},
    'BilibiliMusicClient': {'label': '哔哩哔哩',   'short': 'Bilibili',   'default': True},
    'GequkeMusicClient':   {'label': '歌曲客',     'short': 'Gequke',     'default': False},
    'BuguyyMusicClient':   {'label': '不咕音乐',   'short': 'Buguyy',     'default': False},
    'BodianMusicClient':   {'label': '波点音乐',   'short': 'Bodian',     'default': True},
    'JBSouMusicClient':    {'label': 'JB搜',      'short': 'JBSou',      'default': False},
    'FiveSingMusicClient': {'label': '5sing',     'short': 'FiveSing',   'default': True},
    'StreetVoiceMusicClient': {'label': '街声',    'short': 'StreetVoice', 'default': False},
    # 下面几个是 2026-12 实测能出真实直链后补上的（详见 部署说明.md 的源表）
    'QianqianMusicClient': {'label': '千千音乐',   'short': 'Qianqian',   'default': False},
    'KugouMusicClient':    {'label': '酷狗音乐',   'short': 'Kugou',      'default': False},
    'AudiusMusicClient':   {'label': 'Audius',    'short': 'Audius',     'default': False},
    'JamendoMusicClient':  {'label': 'Jamendo',   'short': 'Jamendo',    'default': False},
    # 汽水音乐 uses its own module (soda_source.py): musicdl's built-in client hits a
    # signed Android endpoint that now answers empty, so we drive the PC endpoints.
    'SodaMusicClient':     {'label': '汽水音乐',   'short': 'Soda',       'default': True},
}
SOURCE_ORDER = ['MiguMusicClient', 'SodaMusicClient', 'QQMusicClient', 'NeteaseMusicClient',
                'KugouMusicClient', 'KuwoMusicClient', 'QianqianMusicClient', 'BilibiliMusicClient',
                'BodianMusicClient', 'GequbaoMusicClient', 'BuguyyMusicClient', 'GequkeMusicClient',
                'FiveSingMusicClient', 'StreetVoiceMusicClient', 'JBSouMusicClient',
                'AudiusMusicClient', 'JamendoMusicClient']

SEARCH_SIZE_PER_SOURCE = 8       # how many tracks to try to resolve per source
PER_SOURCE_TIMEOUT = 45          # seconds before a hanging source is abandoned
# 酷狗/网易云的接口能通，但解析链路很长，45 秒不够；单给它们放宽，其余照旧。
SOURCE_TIMEOUT = {
    'KugouMusicClient': 150,
    'NeteaseMusicClient': 200,
    'GequkeMusicClient': 60,
    'QQMusicClient': 70,
}
RESULT_EXT_TO_MIME = {
    'mp3': 'audio/mpeg', 'flac': 'audio/flac', 'wav': 'audio/wav',
    'm4a': 'audio/mp4', 'aac': 'audio/aac', 'ape': 'audio/x-ape', 'ogg': 'audio/ogg',
}


# ---------------------------------------------------------------------------
# musicdl client manager (one MusicClient, lazily built, holds all sources)
# ---------------------------------------------------------------------------
class ClientManager:
    '''Lazily build one MusicClient per source. Building them separately keeps a
    single broken / cookie-hungry platform from taking down every other source.'''

    def __init__(self):
        self._lock = threading.Lock()
        self._cls = {}

    def _build(self, source):
        if source == 'SodaMusicClient':
            SODA.size = SEARCH_SIZE_PER_SOURCE
            return SODA
        cfg = {source: {'search_size_per_source': SEARCH_SIZE_PER_SOURCE, 'disable_print': True}}
        mc = musicdl.MusicClient(music_sources=[source], init_music_clients_cfg=cfg)
        return mc.music_clients[source]

    def client(self, source):
        with self._lock:
            if source not in self._cls:
                self._cls[source] = self._build(source)
            return self._cls[source]


MANAGER = ClientManager()


# ---------------------------------------------------------------------------
# tags of files already on disk: embedded cover art + lyrics, so a downloaded
# song looks the same in the player as a freshly searched one
# ---------------------------------------------------------------------------
TAG_CACHE = {}
TAG_LOCK = threading.Lock()


def _local_tags(path):
    '''Return (cover_bytes, cover_mime, lyric_text) read from the file itself.
    Cached on (path, mtime, size) so listing 30 tracks stays instant.'''
    try:
        st = os.stat(path)
        key = (os.path.abspath(path), int(st.st_mtime), st.st_size)
    except OSError:
        return b'', '', ''
    with TAG_LOCK:
        hit = TAG_CACHE.get(key)
    if hit is not None:
        return hit

    cover, mime, lyric = b'', '', ''
    try:
        audio = mutagen.File(path)
    except Exception:
        audio = None

    def first_text(*names):
        for name in names:
            try:
                value = audio.tags.get(name)
            except Exception:
                continue
            if value is None:
                continue
            if isinstance(value, (list, tuple)):
                value = value[0] if value else None
            if value is not None:
                text = str(value).strip()
                if text:
                    return text
        return ''

    if audio is not None:
        tags = getattr(audio, 'tags', None)
        pics = getattr(audio, 'pictures', None)          # FLAC / Ogg
        if pics:
            try:
                cover = bytes(pics[0].data)
                mime = pics[0].mime or 'image/jpeg'
            except Exception:
                pass
        if tags is not None:
            if not cover:
                try:
                    apics = tags.getall('APIC')          # MP3
                    if apics:
                        cover = bytes(apics[0].data)
                        mime = apics[0].mime or 'image/jpeg'
                except Exception:
                    pass
            if not cover:
                try:
                    covr = tags.get('covr')              # M4A / MP4
                    if covr:
                        cover = bytes(covr[0])
                        fmt = getattr(covr[0], 'imageformat', None)
                        mime = 'image/png' if fmt == 14 else 'image/jpeg'
                except Exception:
                    pass
            try:
                uslt = tags.getall('USLT')               # MP3
                if uslt:
                    lyric = str(uslt[0].text or '').strip()
            except Exception:
                pass
            if not lyric:
                lyric = first_text('lyrics', 'LYRICS', 'unsyncedlyrics', '©lyr', 'unsynced lyrics')

    if not cover:
        mime = ''
    result = (cover, mime, lyric)
    with TAG_LOCK:
        if len(TAG_CACHE) > 600:
            TAG_CACHE.clear()
        TAG_CACHE[key] = result
    return result


def _local_cover(path):
    cover, mime, _ = _local_tags(path)
    return cover, (mime or 'image/jpeg')


def _local_lyric(path):
    return _local_tags(path)[2]


# ---------------------------------------------------------------------------
# meta lookup: downloaded files often carry no tags at all, so missing cover /
# lyric are filled in by searching the same song once and cached on disk
# ---------------------------------------------------------------------------
META_DIR = os.path.join(HERE, 'data', 'meta')
META_LOCK = threading.Lock()
META_JOBS = set()


def _meta_key(name, singer):
    raw = f'{name}|{singer}'.strip().lower()
    return hashlib.md5(raw.encode('utf-8')).hexdigest()[:16]


def _meta_path(key):
    return os.path.join(META_DIR, key + '.json')


def _meta_read(key):
    try:
        with open(_meta_path(key), 'r', encoding='utf-8') as fp:
            data = json.load(fp)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _meta_write(key, data):
    os.makedirs(META_DIR, exist_ok=True)
    tmp = _meta_path(key) + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as fp:
        json.dump(data, fp, ensure_ascii=False)
    os.replace(tmp, _meta_path(key))


def _norm_title(text):
    return re.sub(r'[\s\-_·•()\[\]【】《》<>|/\\]', '', str(text or '')).lower()


def _norm_artist(text):
    return re.sub(r'[\s\-_·•&,，、/()\[\]【】]', '', str(text or '')).lower()


def _meta_score(song, want_title, want_artist):
    '''Only accept a hit that really is the same song: an exact title beats a
    partial one, and the artist has to show up too.'''
    title = _norm_title(getattr(song, 'song_name', ''))
    artist = _norm_artist(getattr(song, 'singers', ''))
    score = 0
    if want_title and title == want_title:
        score += 10
    elif want_title and (want_title in title or title in want_title):
        score += 5
    if want_artist and artist and (want_artist in artist or artist in want_artist):
        score += 6
    return score


def _is_placeholder_lyric(text):
    '''Migu answers "作词：未知 / 作曲：未知" for tracks it has no lyrics for.'''
    body = str(text or '').strip()
    if len(body) < 20:
        return True
    for marker in ('作词：未知', '作曲：未知', '暂无歌词', '纯音乐，请欣赏'):
        if marker in body and len(body) < 120:
            return True
    return False


def _meta_fetch(name, singer, key):
    '''Search the same song on the fast sources and keep whatever art/lyrics come
    back. Runs in a worker thread; done once per song, then served from disk.'''
    keyword = f'{name} {singer}'.strip()
    want_title, want_artist = _norm_title(name), _norm_artist(singer)
    found = None
    for source in ('MiguMusicClient', 'BodianMusicClient'):
        try:
            client = MANAGER.client(source)
            urls = client._constructsearchurls(keyword=keyword, rule={}, request_overrides={})
            bucket = []
            _safe_search(client, keyword, urls[0] if urls else '', bucket, _NullProgress())
        except Exception:
            continue
        if not bucket:
            continue
        best, best_score = None, 0
        for song in bucket:
            score = _meta_score(song, want_title, want_artist)
            if score > best_score:
                best, best_score = song, score
        if best is None or best_score < 5:
            continue
        cover = str(getattr(best, 'cover_url', '') or '')
        lyric = str(getattr(best, 'lyric', '') or '')
        if _is_placeholder_lyric(lyric):
            lyric = ''
        if not cover and not lyric:
            continue
        headers = dict(getattr(client, 'default_download_headers', {}) or {})
        headers.update(dict(getattr(best, 'default_download_headers', {}) or {}))
        found = {'cover_url': cover, 'headers': headers, 'lyric': lyric,
                 'source': source, 'matched': str(getattr(best, 'song_name', '')),
                 'at': time.time()}
        break
    _meta_write(key, found or {'cover_url': '', 'headers': {}, 'lyric': '',
                               'source': '', 'at': time.time()})


def _meta_ensure(name, singer):
    '''Return (key, cached_or_None). Starts a background lookup when missing.'''
    key = _meta_key(name, singer)
    cached = _meta_read(key)
    if cached is not None:
        return key, cached
    with META_LOCK:
        if key in META_JOBS:
            return key, None
        META_JOBS.add(key)

    def run():
        try:
            _meta_fetch(name, singer, key)
        finally:
            with META_LOCK:
                META_JOBS.discard(key)

    threading.Thread(target=run, daemon=True).start()
    return key, None


def _meta_cover_bytes(key, meta=None):
    meta = meta or _meta_read(key)
    if not meta or not meta.get('cover_url'):
        return b'', ''
    try:
        up = requests.get(meta['cover_url'], headers=meta.get('headers') or {},
                          timeout=(8, 15), verify=False)
        if up.status_code >= 400:
            return b'', ''
        return up.content, up.headers.get('Content-Type', 'image/jpeg')
    except Exception:
        return b'', ''


def _local_cover_or_meta(path, name, singer, allow_job=False):
    '''Embedded art first; otherwise the cached online cover. `allow_job` starts a
    lookup — list views keep it off, playback turns it on.'''
    cover, mime = _local_cover(path)
    if cover:
        return cover, mime
    key = _meta_key(name, singer)
    meta = _meta_read(key)
    if meta is None and allow_job:
        key, meta = _meta_ensure(name, singer)
    if meta and meta.get('cover_url'):
        return _meta_cover_bytes(key, meta)
    return b'', ''


def _local_lyric_or_meta(path, name, singer, allow_job=False):
    lyric = _local_lyric(path)
    if lyric:
        return lyric
    key = _meta_key(name, singer)
    meta = _meta_read(key)
    if meta is None and allow_job:
        key, meta = _meta_ensure(name, singer)
    return (meta or {}).get('lyric', '')


# ---------------------------------------------------------------------------
# in-memory registry: token -> resolved track (so play/download need no re-search)
# ---------------------------------------------------------------------------
class TrackRegistry:
    def __init__(self):
        self._lock = threading.Lock()
        self._tracks = {}

    def add(self, song_info, source):
        token = uuid.uuid4().hex[:16]
        client = MANAGER.client(source)
        headers = dict(getattr(client, 'default_download_headers', {}) or {})
        headers.update(dict(getattr(song_info, 'default_download_headers', {}) or {}))
        cookies = dict(getattr(client, 'default_download_cookies', {}) or {})
        cookies.update(dict(getattr(song_info, 'default_download_cookies', {}) or {}))
        with self._lock:
            self._tracks[token] = {
                'song_info': song_info,
                'source': source,
                'headers': headers,
                'cookies': cookies,
            }
        return token

    def get(self, token):
        with self._lock:
            return self._tracks.get(token)

    def add_external(self, song_info, source, headers=None, cookies=None):
        '''Register a track that did not come from a live search (e.g. a favorite
        replayed from disk), keeping its own request headers/cookies.'''
        token = uuid.uuid4().hex[:16]
        with self._lock:
            self._tracks[token] = {
                'song_info': song_info,
                'source': source,
                'headers': dict(headers or {}),
                'cookies': dict(cookies or {}),
            }
        return token


REGISTRY = TrackRegistry()


# ---------------------------------------------------------------------------
# favorites: persisted to disk, survived restarts, re-resolved when stale
# ---------------------------------------------------------------------------
FAV_DIR = os.path.join(HERE, 'data')
FAV_FILE = os.path.join(FAV_DIR, 'favorites.json')
FAV_LOCK = threading.Lock()


def _fav_read():
    with FAV_LOCK:
        try:
            with open(FAV_FILE, 'r', encoding='utf-8') as fp:
                data = json.load(fp)
            return data if isinstance(data, list) else []
        except Exception:
            return []


def _fav_write(items):
    with FAV_LOCK:
        os.makedirs(FAV_DIR, exist_ok=True)
        tmp = FAV_FILE + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as fp:
            json.dump(items, fp, ensure_ascii=False, indent=1)
        os.replace(tmp, FAV_FILE)


def _fav_key(source, song_name, singers):
    return '|'.join([str(source or ''), str(song_name or ''), str(singers or '')]).strip().lower()


def _fav_ordered(items):
    '''Display order is stored explicitly (field `order`), so an order the user
    dragged into place survives a restart. Older files without it fall back to
    newest-first once, then get stamped.'''
    changed = False
    if items and not all('order' in f for f in items):
        for f in items:
            f['order'] = -float(f.get('added_at') or 0)
        changed = True
    return items, changed


def _fav_next_order(items):
    '''New favorites go to the top of the list.'''
    orders = [float(f.get('order', 0)) for f in items]
    return (min(orders) - 1) if orders else 0


def _fav_public(fav):
    has_cover = bool(fav.get('cover_url'))
    if not has_cover and fav.get('local_path'):
        try:
            has_cover = bool(_local_cover(fav['local_path'])[0])
        except Exception:
            has_cover = False
    return {
        'id': fav['id'],
        'song_name': fav.get('song_name', ''),
        'singers': fav.get('singers', ''),
        'album': fav.get('album', ''),
        'source': SUPPORTED_SOURCES.get(fav.get('source'), {}).get('short', fav.get('source', '')),
        'source_label': SUPPORTED_SOURCES.get(fav.get('source'), {}).get('label', fav.get('source', '')),
        'ext': fav.get('ext', ''),
        'file_size': fav.get('file_size', ''),
        'duration': fav.get('duration', ''),
        'has_cover': has_cover,
        'local': bool(fav.get('local_path')),
        'added_at': fav.get('added_at', 0),
    }


def _fav_from_entry(entry):
    '''Build a favorite record out of a live search result in the registry.'''
    song = entry['song_info']
    def s(v):
        return '' if v is None else str(v)
    cover = s(getattr(song, 'cover_url', ''))
    if cover.startswith('/'):          # already a local proxy path
        cover = ''
    return {
        'id': uuid.uuid4().hex[:12],
        'key': _fav_key(entry['source'], s(getattr(song, 'song_name', '')), s(getattr(song, 'singers', ''))),
        'source': entry['source'],
        'song_name': s(getattr(song, 'song_name', '')),
        'singers': s(getattr(song, 'singers', '')),
        'album': s(getattr(song, 'album', '')),
        'ext': s(getattr(song, 'ext', '')).lower().lstrip('.') or 'mp3',
        'file_size': s(getattr(song, 'file_size', '')),
        'duration': s(getattr(song, 'duration', '')),
        'cover_url': cover,
        'url': s(getattr(song, 'download_url', '')),
        'headers': dict(entry.get('headers') or {}),
        'cookies': dict(entry.get('cookies') or {}),
        'added_at': int(time.time()),
    }


def _fav_from_history(rec):
    '''Favorite a song that already sits on disk: keep pointing at the local
    file, so it plays instantly and never expires like a share link does.'''
    path = rec.get('path') or ''
    ext = (rec.get('ext') or os.path.splitext(path)[1].lstrip('.') or 'mp3').lower()
    try:
        size = os.path.getsize(path)
        size_str = f'{size / 1048576:.2f} MB'
    except OSError:
        size_str = ''
    return {
        'id': uuid.uuid4().hex[:12],
        'key': 'local|' + os.path.abspath(path).lower(),
        'source': rec.get('source', ''),
        'song_name': rec.get('song_name', ''),
        'singers': rec.get('singers', ''),
        'album': rec.get('album', ''),
        'ext': ext,
        'file_size': size_str,
        'duration': '',
        'cover_url': '',
        'url': '',
        'headers': {},
        'cookies': {},
        'local_path': os.path.abspath(path),
        'added_at': int(time.time()),
    }


def _fav_local_song(fav):
    '''Wrap a local favorite as a track the player can stream from disk.'''
    path = fav['local_path']
    size = os.path.getsize(path)
    return SimpleNamespace(
        download_url='', ext=fav.get('ext') or 'mp3', local_path=path,
        cover_url='', lyric='',
        song_name=fav.get('song_name', ''), singers=fav.get('singers', ''),
        album=fav.get('album', ''), file_size=f'{size / 1048576:.2f} MB',
        duration=fav.get('duration', ''), source=fav.get('source'),
        identifier=fav.get('id'),
    )


def _fav_alive(fav):
    if fav.get('local_path'):
        return os.path.exists(fav['local_path'])
    url = fav.get('url')
    if not isinstance(url, str) or not url.startswith('http'):
        return False
    try:
        headers = dict(fav.get('headers') or {})
        headers['Range'] = 'bytes=0-1'
        with requests.get(url, headers=headers, cookies=fav.get('cookies') or {},
                          stream=True, timeout=(6, 8), verify=False) as r:
            ok = r.status_code in (200, 206)
            r.close()
        return ok
    except Exception:
        return False


def _fav_reresolve(fav):
    '''The stored share link expired (they usually do). Search the same source
    again and pick the closest match, then refresh the stored record.'''
    source = fav.get('source')
    client = MANAGER.client(source)
    keyword = f"{fav.get('song_name', '')} {fav.get('singers', '')}".strip()
    urls = client._constructsearchurls(keyword=keyword, rule={}, request_overrides={})
    bucket = []
    _safe_search(client, keyword, urls[0] if urls else '', bucket, _NullProgress())
    want_name = (fav.get('song_name') or '').strip()
    best, fallback = None, None
    for song in bucket:
        if not isinstance(getattr(song, 'download_url', None), str):
            continue
        if fallback is None:
            fallback = song
        if (str(getattr(song, 'song_name', '')) or '').strip() == want_name:
            best = song
            break
    song = best or fallback
    if song is None:
        return None
    live = REGISTRY.add(song, source)
    fresh = REGISTRY.get(live)
    fav['url'] = str(getattr(song, 'download_url', ''))
    fav['ext'] = (str(getattr(song, 'ext', '')) or fav.get('ext') or 'mp3').lower().lstrip('.')
    fav['cover_url'] = str(getattr(song, 'cover_url', '') or '') or fav.get('cover_url', '')
    fav['file_size'] = str(getattr(song, 'file_size', '') or fav.get('file_size', ''))
    fav['duration'] = str(getattr(song, 'duration', '') or fav.get('duration', ''))
    fav['headers'] = dict(fresh.get('headers') or {})
    fav['cookies'] = dict(fresh.get('cookies') or {})
    return song



class _NullProgress:
    '''A no-op stand-in for rich.Progress so we can call musicdl's `_search`
    without rendering anything to a terminal.'''
    def add_task(self, *a, **k): return 0
    def update(self, *a, **k): pass
    def advance(self, *a, **k): pass
    def __getattr__(self, _): return lambda *a, **k: None


# ---------------------------------------------------------------------------
# popularity: the strongest "how hot is this" counter a source hands us
# ---------------------------------------------------------------------------
# Key names differ per platform and float around inside nested result objects, so
# the walker matches on name and ignores anything too small to be a real counter
# (payment flags like play=1 / download=1 are the usual false positives).
HOT_KINDS = {
    'play': ('play', 'playcnt', 'playnum', 'plays_count', 'play_count', 'view', 'views'),
    'download': ('downloadcnt', 'download_count', 'downloads_count'),
    'collect': ('count_collected', 'collectcnt', 'collect_count', 'likes_count'),
}
HOT_LABELS = {'play': '播放', 'download': '下载', 'collect': '收藏'}
HOT_MIN = 1000         # below this it is a flag, not a count


def _hot_number(value):
    '''Parse a counter, rejecting the permission bitmasks some platforms ship
    (`play: "1111"`, `download: "1100"` — strings made only of 0/1).'''
    if isinstance(value, bool):
        return 0
    if isinstance(value, str):
        text = value.strip()
        if not text.isdigit() or set(text) <= {'0', '1'}:
            return 0
        return int(text)
    if isinstance(value, (int, float)):
        return int(value)
    return 0


def _hot_of(song_info):
    '''Return (count, kind) — play beats download beats collect. Sources with no
    counter at all (QQ, 酷我, 波点, 歌曲宝…) return (0, '').'''
    best = {'play': 0, 'download': 0, 'collect': 0}

    def walk(node, depth=0):
        if depth > 4:
            return
        if isinstance(node, dict):
            for key, value in node.items():
                name = str(key).lower()
                if isinstance(value, (int, float, str)):
                    num = _hot_number(value)
                    if num >= HOT_MIN:
                        for kind, names in HOT_KINDS.items():
                            if name in names and num > best[kind]:
                                best[kind] = num
                walk(value, depth + 1)
        elif isinstance(node, list):
            for item in node[:8]:
                walk(item, depth + 1)

    walk(getattr(song_info, 'raw_data', {}) or {})
    for kind in ('play', 'download', 'collect'):
        if best[kind]:
            return best[kind], kind
    return 0, ''


def _dedupe_key(song_info):
    '''Per-source canonical id, so the same upload split into several parts (the
    B站 multi-P case) collapses to one row. Empty when the source has none.'''
    raw = getattr(song_info, 'raw_data', {}) or {}

    def find(node, names, depth=0):
        if depth > 3:
            return ''
        if isinstance(node, dict):
            for key, value in node.items():
                if str(key).lower() in names and isinstance(value, (str, int)):
                    return str(value)
            for value in node.values():
                got = find(value, names, depth + 1)
                if got:
                    return got
        elif isinstance(node, list):
            for item in node[:3]:
                got = find(item, names, depth + 1)
                if got:
                    return got
        return ''

    return find(raw, {'bvid', 'aid', 'track_id', 'trackid', 'songid'})


def _track_payload(song_info, token):
    '''Serialize a SongInfo into the minimal JSON the frontend needs.'''
    def s(v):
        return '' if v is None else str(v)
    ext = s(song_info.ext).lower().lstrip('.')
    hot, hot_kind = _hot_of(song_info)
    return {
        'token': token,
        'dedupe_key': _dedupe_key(song_info),
        'source': SUPPORTED_SOURCES.get(s(song_info.source), {}).get('short', s(song_info.source)),
        'source_label': SUPPORTED_SOURCES.get(s(song_info.source), {}).get('label', s(song_info.source)),
        'song_name': s(song_info.song_name) or '未知曲目',
        'singers': s(song_info.singers) or '未知艺人',
        'album': s(song_info.album),
        'ext': ext,
        'file_size': s(song_info.file_size),
        'duration': s(song_info.duration),
        'cover_url': s(song_info.cover_url),
        'has_lyric': bool(getattr(song_info, 'lyric', None)),
        'lossless': ext in {'flac', 'wav', 'ape', 'alac'},
        'hot': hot,
        'hot_kind': hot_kind,
        'local': bool(getattr(song_info, 'local_path', '')),
    }


# ---------------------------------------------------------------------------
# streaming search: drive musicdl per result, emit each track as it resolves
# ---------------------------------------------------------------------------
CANCEL_LOCK = threading.Lock()
CANCEL_EVENTS = {}      # search sid -> threading.Event (set by 暂停)


def search_stream(keyword, sources, cancel=None):
    '''Generator yielding SSE messages. Every source runs concurrently; each
    resolved track is pushed the moment musicdl appends it to its result list.

    `cancel` (a threading.Event) is owned by the request: when the user hits
    暂停 we stop emitting immediately and let each source thread wind down on its
    own instead of waiting out the per-source watchdog.'''
    out = queue.Queue()
    seen_identifiers = set()
    seen_lock = threading.Lock()
    active = {'n': 0}

    def stopped():
        return cancel is not None and cancel.is_set()

    def emit(event, data):
        if stopped():
            return
        out.put(f'event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n')

    def run_source(source):
        try:
            client = MANAGER.client(source)
            progress = _NullProgress()
            try:
                search_urls = client._constructsearchurls(keyword=keyword, rule={}, request_overrides={})
            except Exception as err:
                emit('source_error', {'source': source, 'message': str(err)})
                return
            buckets = [[] for _ in search_urls]
            threads = []
            for i, url in enumerate(search_urls):
                t = threading.Thread(
                    target=_safe_search,
                    args=(client, keyword, url, buckets[i], progress),
                    daemon=True,
                )
                t.start()
                threads.append(t)

            deadline = time.time() + SOURCE_TIMEOUT.get(source, PER_SOURCE_TIMEOUT)
            cursors = [0] * len(buckets)
            count = 0
            while True:
                if stopped():
                    return
                drained = _drain(buckets, cursors, source, seen_identifiers, seen_lock, emit)
                count += drained
                alive = any(t.is_alive() for t in threads)
                if not alive or time.time() > deadline:
                    break
                time.sleep(0.12)
            # final flush of anything that landed at the very end
            count += _drain(buckets, cursors, source, seen_identifiers, seen_lock, emit)
            timed_out = any(t.is_alive() for t in threads)
            emit('source_done', {'source': source, 'count': count, 'timed_out': timed_out})
        except Exception as err:
            emit('source_error', {'source': source, 'message': str(err)})
        finally:
            with seen_lock:
                active['n'] -= 1
                if active['n'] == 0:
                    out.put(None)  # sentinel: all sources finished

    valid = [s for s in SOURCE_ORDER if s in sources]
    if not valid:
        yield 'event: done\ndata: {"count": 0}\n\n'
        return

    active['n'] = len(valid)
    for source in valid:
        emit('source_start', {'source': source,
                              'label': SUPPORTED_SOURCES[source]['label']})
        threading.Thread(target=run_source, args=(source,), daemon=True).start()

    total = 0
    while True:
        if stopped():
            break
        try:
            msg = out.get(timeout=0.3)
        except queue.Empty:
            continue
        if msg is None:
            break
        if msg.startswith('event: result'):
            total += 1
        yield msg
    if not stopped():
        yield f'event: done\ndata: {{"count": {total}}}\n\n'


def _safe_search(client, keyword, url, bucket, progress):
    '''musicdl's `_search` signature drifted across versions (older builds take a
    `progress_id`, current ones don't), so call it in the form the client accepts.'''
    try:
        kw = dict(keyword=keyword, search_url=url, request_overrides={},
                  song_infos=bucket, progress=progress)
        try:
            client._search(**kw)
        except TypeError as err:
            if 'progress_id' not in str(err):
                raise
            client._search(progress_id=0, **kw)
    except Exception:
        pass


def _drain(buckets, cursors, source, seen, lock, emit):
    '''Emit every newly-appeared track across all page buckets; dedup by id.'''
    emitted = 0
    for i, bucket in enumerate(buckets):
        while cursors[i] < len(bucket):
            song_info = bucket[cursors[i]]
            cursors[i] += 1
            try:
                ident = str(getattr(song_info, 'identifier', None))
                with lock:
                    if ident in seen:
                        continue
                    seen.add(ident)
                token = REGISTRY.add(song_info, source)
                emit('result', _track_payload(song_info, token))
                emitted += 1
            except Exception:
                continue
    return emitted


# ---------------------------------------------------------------------------
# downloads: chunked, with live progress, using the musicdl-resolved URL
# ---------------------------------------------------------------------------
DOWNLOADS = {}
DL_LOCK = threading.Lock()


def _safe_name(name):
    name = re.sub(r'[\\/:*?"<>|]', '_', name or 'track').strip()
    return name[:120] or 'track'


def run_download(download_id, token):
    entry = REGISTRY.get(token)
    if not entry:
        _set_dl(download_id, status='error', message='曲目已过期，请重新搜索')
        return
    song = entry['song_info']
    url = getattr(song, 'download_url', None)
    if not isinstance(url, str) or not url.startswith('http'):
        _set_dl(download_id, status='error', message='该曲目没有可用的下载地址')
        return

    ext = (str(song.ext) or 'mp3').lstrip('.')
    fname = f"{_safe_name(str(song.song_name))} - {_safe_name(str(song.singers))}.{ext}"
    path = os.path.join(DOWNLOAD_DIR, fname)
    # never overwrite an existing file: append (2), (3), ... like a normal download
    if os.path.exists(path):
        stem, dot, tail = fname.rpartition('.')
        n = 2
        while os.path.exists(path):
            path = os.path.join(DOWNLOAD_DIR, f"{stem} ({n}).{tail}")
            n += 1
        fname = os.path.basename(path)

    try:
        with requests.get(url, headers=entry['headers'], cookies=entry['cookies'],
                          stream=True, timeout=(10, 30), verify=False) as resp:
            resp.raise_for_status()
            total = int(float(resp.headers.get('Content-Length', 0) or 0))
            if total <= 0:
                total = int(getattr(song, 'file_size_bytes', 0) or 0)
            _set_dl(download_id, status='downloading', total=total, downloaded=0,
                    name=fname, path=path)
            done = 0
            last = time.time()
            last_bytes = 0
            tmp = path + '.part'
            with open(tmp, 'wb') as fp:
                for chunk in resp.iter_content(chunk_size=256 * 1024):
                    if not chunk:
                        continue
                    fp.write(chunk)
                    done += len(chunk)
                    now = time.time()
                    if now - last >= 0.25:
                        speed = (done - last_bytes) / (now - last)
                        _set_dl(download_id, downloaded=done, total=total, speed=speed)
                        last, last_bytes = now, done
            os.replace(tmp, path)
            _set_dl(download_id, status='done', downloaded=done,
                    total=total or done, speed=0, name=fname, path=path)
            _hist_add(entry, song, path, done)
    except Exception as err:
        _set_dl(download_id, status='error', message=str(err))


def _set_dl(download_id, **fields):
    with DL_LOCK:
        rec = DOWNLOADS.setdefault(download_id, {})
        rec.update(fields)
        rec['updated'] = time.time()


def _get_dl(download_id):
    with DL_LOCK:
        return dict(DOWNLOADS.get(download_id, {}))


# ---------------------------------------------------------------------------
# download history: every finished download is remembered on disk, so the
# drawer still tells you what you grabbed (and where) after a restart
# ---------------------------------------------------------------------------
HIST_FILE = os.path.join(FAV_DIR, 'downloads.json')
HIST_LOCK = threading.Lock()
HIST_MAX = 500


def _hist_read():
    with HIST_LOCK:
        try:
            with open(HIST_FILE, 'r', encoding='utf-8') as fp:
                data = json.load(fp)
            return data if isinstance(data, list) else []
        except Exception:
            return []


def _hist_write(items):
    with HIST_LOCK:
        os.makedirs(FAV_DIR, exist_ok=True)
        tmp = HIST_FILE + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as fp:
            json.dump(items, fp, ensure_ascii=False, indent=1)
        os.replace(tmp, HIST_FILE)


def _hist_add(entry, song, path, size):
    def s(v):
        return '' if v is None else str(v)
    rec = {
        'id': uuid.uuid4().hex[:12],
        'song_name': s(getattr(song, 'song_name', '')),
        'singers': s(getattr(song, 'singers', '')),
        'album': s(getattr(song, 'album', '')),
        'source': s(entry.get('source', '')),
        'ext': s(getattr(song, 'ext', '')).lower().lstrip('.'),
        'size': int(size or 0),
        'path': path,
        'finished_at': time.time(),
    }
    items = _hist_read()
    items.insert(0, rec)
    _hist_write(items[:HIST_MAX])
    return rec


def _hist_public(rec):
    path = rec.get('path', '')
    src = rec.get('source', '')
    try:
        exists = bool(path) and os.path.exists(path)
        size = os.path.getsize(path) if exists else int(rec.get('size') or 0)
    except OSError:
        exists, size = False, int(rec.get('size') or 0)
    has_cover = False
    if exists:
        has_cover = bool(_local_cover_or_meta(path, rec.get('song_name', ''),
                                             rec.get('singers', ''))[0])
    return {
        'id': rec.get('id', ''),
        'song_name': rec.get('song_name', ''),
        'singers': rec.get('singers', ''),
        'album': rec.get('album', ''),
        'source': SUPPORTED_SOURCES.get(src, {}).get('short', src),
        'source_label': SUPPORTED_SOURCES.get(src, {}).get('label', src),
        'ext': rec.get('ext', ''),
        'size': size,
        'file_name': os.path.basename(path),
        'path': path,
        'exists': exists,
        'has_cover': has_cover,
        'finished_at': rec.get('finished_at', 0),
    }


def _hist_seed_from_folder():
    '''First run only: adopt the audio files already sitting in the download
    folder, so the history is not empty right after the upgrade.'''
    if os.path.exists(HIST_FILE):
        return
    items = []
    try:
        for name in os.listdir(DOWNLOAD_DIR):
            ext = os.path.splitext(name)[1].lower().lstrip('.')
            if ext not in {'mp3', 'flac', 'm4a', 'aac', 'wav', 'ape', 'ogg', 'opus'}:
                continue
            path = os.path.join(DOWNLOAD_DIR, name)
            if not os.path.isfile(path):
                continue
            stem = os.path.splitext(name)[0]
            title, sep, artist = stem.rpartition(' - ')
            if not sep:
                title, artist = stem, ''
            try:
                size = os.path.getsize(path)
                when = os.path.getmtime(path)
            except OSError:
                continue
            items.append({
                'id': uuid.uuid4().hex[:12],
                'song_name': title,
                'singers': artist,
                'album': '',
                'source': '',
                'ext': ext,
                'size': size,
                'path': path,
                'finished_at': when,
            })
    except Exception:
        return
    items.sort(key=lambda r: r['finished_at'], reverse=True)
    _hist_write(items[:HIST_MAX])


_hist_seed_from_folder()


def _hist_locate(hist_id):
    '''Find a record and make sure the file it points at is still inside the
    download folder — the drawer must not be able to open arbitrary paths.'''
    for rec in _hist_read():
        if rec.get('id') != hist_id:
            continue
        path = os.path.abspath(rec.get('path') or '')
        root = os.path.abspath(DOWNLOAD_DIR)
        try:
            inside = os.path.commonpath([path, root]) == root
        except ValueError:
            inside = False
        if not inside or not os.path.exists(path):
            return None
        return path
    return None


def _hist_local_song(rec):
    '''Wrap a downloaded file as a track the built-in player can stream.'''
    path = os.path.abspath(rec['path'])
    size = os.path.getsize(path)
    ext = (rec.get('ext') or os.path.splitext(path)[1].lstrip('.') or 'mp3').lower()
    return SimpleNamespace(
        download_url='', ext=ext, local_path=path, cover_url='', lyric='',
        song_name=rec.get('song_name', ''), singers=rec.get('singers', ''),
        album=rec.get('album', ''), file_size=f'{size / 1048576:.2f} MB',
        duration='', source=rec.get('source', ''), identifier=rec.get('id', ''),
    )


def _attach_local_art(song, token):
    '''A local track only advertises a cover once its token is known, because the
    frontend always asks /api/cover/<token>.'''
    try:
        if _local_cover(song.local_path)[0]:
            song.cover_url = f'/api/cover/{token}'
    except Exception:
        pass
    return song


# ---------------------------------------------------------------------------
# Flask app + routes
# ---------------------------------------------------------------------------
app = Flask(__name__, static_folder=None)
requests.packages.urllib3.disable_warnings()


@app.route('/')
def index():
    return send_from_directory(STATIC_DIR, 'index.html')


@app.route('/static/<path:fname>')
def static_files(fname):
    return send_from_directory(STATIC_DIR, fname)


@app.route('/manifest.webmanifest')
def manifest():
    resp = send_from_directory(STATIC_DIR, 'manifest.webmanifest')
    resp.headers['Content-Type'] = 'application/manifest+json; charset=utf-8'
    return resp


@app.route('/api/sources')
def api_sources():
    return jsonify([
        {'id': sid, 'label': SUPPORTED_SOURCES[sid]['label'],
         'short': SUPPORTED_SOURCES[sid]['short'], 'default': SUPPORTED_SOURCES[sid]['default']}
        for sid in SOURCE_ORDER
    ])


# ---------------------------------------------------------------------------
# favorites routes
# ---------------------------------------------------------------------------
@app.route('/api/favorites')
def api_favorites():
    items, changed = _fav_ordered(_fav_read())
    if changed:
        _fav_write(items)
    items.sort(key=lambda f: f.get('order', 0))
    return jsonify({'items': [_fav_public(f) for f in items], 'count': len(items)})


@app.route('/api/favorites/reorder', methods=['POST'])
def api_favorites_reorder():
    '''按前端拖拽后的顺序整体重写 display order。'''
    ids = (request.get_json(force=True, silent=True) or {}).get('ids') or []
    items, _ = _fav_ordered(_fav_read())
    by_id = {f['id']: f for f in items}
    ordered = [by_id[i] for i in ids if i in by_id]
    seen = {f['id'] for f in ordered}
    ordered += [f for f in items if f['id'] not in seen]
    for idx, fav in enumerate(ordered):
        fav['order'] = idx
    _fav_write(ordered)
    return jsonify({'ok': True, 'items': [_fav_public(f) for f in ordered],
                    'count': len(ordered)})


@app.route('/api/favorites', methods=['POST'])
def api_favorites_add():
    data = request.get_json(force=True, silent=True) or {}
    entry = REGISTRY.get(data.get('token'))
    if not entry:
        return jsonify({'error': '曲目已过期，请重新搜索'}), 404
    fav = _fav_from_entry(entry)
    items, _ = _fav_ordered(_fav_read())
    for old in items:
        if old.get('key') == fav['key']:
            return jsonify({'ok': True, 'already': True, 'favorite': _fav_public(old),
                            'count': len(items)})
    fav['order'] = _fav_next_order(items)
    items.append(fav)
    _fav_write(items)
    return jsonify({'ok': True, 'favorite': _fav_public(fav), 'count': len(items)})


@app.route('/api/favorites/<fid>', methods=['DELETE'])
def api_favorites_delete(fid):
    items = _fav_read()
    left = [f for f in items if f.get('id') != fid]
    if len(left) == len(items):
        return jsonify({'error': '收藏不存在'}), 404
    _fav_write(left)
    return jsonify({'ok': True, 'count': len(left)})


@app.route('/api/favorites/<fid>/cover')
def api_favorites_cover(fid):
    fav = next((f for f in _fav_read() if f.get('id') == fid), None)
    if not fav:
        return '', 404
    if fav.get('local_path'):
        cover, mime = _local_cover_or_meta(fav['local_path'], fav.get('song_name', ''),
                                          fav.get('singers', ''))
        if not cover:
            return '', 404
        return Response(cover, mimetype=mime or 'image/jpeg',
                        headers={'Cache-Control': 'public, max-age=86400'})
    if not fav.get('cover_url'):
        return '', 404
    try:
        up = requests.get(fav['cover_url'],
                          headers={'User-Agent': (fav.get('headers') or {}).get('User-Agent', 'Mozilla/5.0')},
                          timeout=(8, 12), verify=False)
        return Response(up.content, status=up.status_code,
                        headers={'Content-Type': up.headers.get('Content-Type', 'image/jpeg'),
                                 'Cache-Control': 'public, max-age=86400'})
    except Exception:
        return '', 502


@app.route('/api/favorites/<fid>/play', methods=['POST'])
def api_favorites_play(fid):
    '''Favorites store a share link that may have expired hours later. Verify it,
    re-resolve from the same source when needed, then hand back a fresh token.'''
    items = _fav_read()
    fav = next((f for f in items if f.get('id') == fid), None)
    if not fav:
        return jsonify({'error': '收藏不存在'}), 404

    if fav.get('local_path'):
        if not os.path.exists(fav['local_path']):
            return jsonify({'error': '本地文件已经不在原来的位置了'}), 404
        song = _fav_local_song(fav)
    elif _fav_alive(fav):
        song = SimpleNamespace(
            download_url=fav.get('url'), ext=fav.get('ext') or 'mp3',
            cover_url=fav.get('cover_url') or '', lyric='',
            song_name=fav.get('song_name', ''), singers=fav.get('singers', ''),
            album=fav.get('album', ''), file_size=fav.get('file_size', ''),
            duration=fav.get('duration', ''), source=fav.get('source'),
            identifier=fav.get('id'),
        )
    else:
        try:
            song = _fav_reresolve(fav)
        except Exception as err:
            return jsonify({'error': f'重新解析失败：{err}'}), 502
        if song is None:
            return jsonify({'error': '链接已失效，且没能重新找到这首歌'}), 502
        for i, old in enumerate(items):
            if old.get('id') == fid:
                items[i] = fav
                break
        _fav_write(items)

    token = REGISTRY.add_external(song, fav.get('source'), fav.get('headers'), fav.get('cookies'))
    if getattr(song, 'local_path', ''):
        _attach_local_art(song, token)
        if not song.cover_url:
            _meta_ensure(song.song_name, song.singers)
    payload = _track_payload(song, token)
    payload['favorite_id'] = fid
    payload['favorite'] = True
    return jsonify(payload)


@app.route('/api/search')
def api_search():
    keyword = (request.args.get('q') or '').strip()
    raw_sources = (request.args.get('sources') or '').strip()
    sources = [s for s in raw_sources.split(',') if s in SUPPORTED_SOURCES]
    if not sources:
        sources = [s for s in SOURCE_ORDER if SUPPORTED_SOURCES[s]['default']]
    if not keyword:
        return jsonify({'error': '请输入搜索关键词'}), 400

    # the browser hands us a session id so 暂停 can reach this exact search
    sid = (request.args.get('sid') or '').strip()[:64]
    cancel = None
    if sid:
        cancel = threading.Event()
        with CANCEL_LOCK:
            CANCEL_EVENTS[sid] = cancel

    @stream_with_context
    def generate():
        try:
            yield 'retry: 10000\n\n'
            for msg in search_stream(keyword, sources, cancel):
                yield msg
        finally:
            if sid:
                with CANCEL_LOCK:
                    CANCEL_EVENTS.pop(sid, None)

    return Response(generate(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})


@app.route('/api/search/cancel', methods=['POST', 'GET'])
def api_search_cancel():
    '''用户点「暂停」时调用：立刻停止该次搜索的推送与轮询。'''
    sid = (request.args.get('sid') or '').strip()
    if not sid:
        body = request.get_json(force=True, silent=True) or {}
        sid = str(body.get('sid') or '').strip()
    with CANCEL_LOCK:
        event = CANCEL_EVENTS.get(sid)
        if event is not None:
            event.set()
    return jsonify({'ok': True, 'cancelled': event is not None})


@app.route('/api/stream/<token>')
def api_stream(token):
    '''Proxy the upstream audio with Range support so <audio> can seek.'''
    entry = REGISTRY.get(token)
    if not entry:
        return 'expired', 404
    song = entry['song_info']
    local = getattr(song, 'local_path', '')
    if local:
        if not os.path.exists(local):
            return 'file gone', 404
        return send_file(local, conditional=True)
    url = getattr(song, 'download_url', None)
    if not isinstance(url, str) or not url.startswith('http'):
        return 'no audio url', 404

    upstream_headers = dict(entry['headers'])
    range_header = request.headers.get('Range')
    if range_header:
        upstream_headers['Range'] = range_header

    try:
        up = requests.get(url, headers=upstream_headers, cookies=entry['cookies'],
                          stream=True, timeout=(10, 30), verify=False)
    except Exception as err:
        return f'upstream error: {err}', 502

    ext = (str(song.ext) or 'mp3').lstrip('.').lower()
    resp_headers = {
        'Content-Type': RESULT_EXT_TO_MIME.get(ext, 'application/octet-stream'),
        'Accept-Ranges': 'bytes',
        'Cache-Control': 'no-cache',
    }
    for h in ('Content-Length', 'Content-Range'):
        if h in up.headers:
            resp_headers[h] = up.headers[h]

    def generate():
        try:
            for chunk in up.iter_content(chunk_size=64 * 1024):
                if chunk:
                    yield chunk
        finally:
            up.close()

    return Response(stream_with_context(generate()), status=up.status_code,
                    headers=resp_headers)


@app.route('/api/cover/<token>')
def api_cover(token):
    '''Proxy cover art (some hosts block hotlinking / need referer).'''
    entry = REGISTRY.get(token)
    if not entry:
        return '', 404
    local = getattr(entry['song_info'], 'local_path', '')
    if local:
        cover, mime = _local_cover_or_meta(
            local, getattr(entry['song_info'], 'song_name', ''),
            getattr(entry['song_info'], 'singers', ''))
        if not cover:
            return '', 404
        return Response(cover, mimetype=mime or 'image/jpeg',
                        headers={'Cache-Control': 'public, max-age=86400'})
    url = getattr(entry['song_info'], 'cover_url', None)
    if not isinstance(url, str) or not url.startswith('http'):
        return '', 404
    try:
        up = requests.get(url, headers={'User-Agent': entry['headers'].get('User-Agent', 'Mozilla/5.0')},
                          timeout=(10, 20), verify=False)
        return Response(up.content, status=up.status_code,
                        headers={'Content-Type': up.headers.get('Content-Type', 'image/jpeg'),
                                 'Cache-Control': 'public, max-age=86400'})
    except Exception:
        return '', 502


@app.route('/api/lyric/<token>')
def api_lyric(token):
    entry = REGISTRY.get(token)
    if not entry:
        return jsonify({'lyric': ''})
    song = entry['song_info']
    local = getattr(song, 'local_path', '')
    if local:
        return jsonify({'lyric': _local_lyric_or_meta(
            local, getattr(song, 'song_name', ''), getattr(song, 'singers', ''))})
    return jsonify({'lyric': getattr(song, 'lyric', '') or ''})


# ---------------------------------------------------------------------------
# 桌面小组件：网页里那台「播放器」把状态报上来，小组件读状态、发遥控指令
# 音频永远在网页里出声，小组件只是一块会跟随的显示 + 遥控面板
# ---------------------------------------------------------------------------
PLAYER_LOCK = threading.Lock()
PLAYER_STATE = {'token': '', 'title': '', 'artist': '', 'playing': False,
                'pos': 0.0, 'dur': 0.0, 'lyric': '', 'ts': 0.0}
PLAYER_CMDS = []            # 待网页执行的遥控指令
PLAYER_CMD_ID = [0]


@app.route('/api/player/report', methods=['POST'])
def api_player_report():
    '''网页每秒钟喊一次：我正在放什么、放到哪、有没有要执行的指令。'''
    data = request.get_json(force=True, silent=True) or {}
    with PLAYER_LOCK:
        prev = PLAYER_STATE
        fresh = (time.time() - (prev.get('ts') or 0)) < 3
        same_song = bool(data.get('token')) and data.get('token') == prev.get('token')
        # 开了两个页面时，正在放的那个说了算：暂停状态不能盖掉另一路正在放的歌
        if not (fresh and prev.get('playing') and not data.get('playing') and not same_song):
            for key in ('token', 'title', 'artist', 'playing', 'pos', 'dur', 'lyric'):
                if key in data:
                    PLAYER_STATE[key] = data[key]
            PLAYER_STATE['ts'] = time.time()
        since = int(data.get('since') or 0)
        now = time.time()
        # 超过 8 秒没人领的指令就别再执行了（网页关着时点的按钮不该在下次打开时突然生效）
        PLAYER_CMDS[:] = [c for c in PLAYER_CMDS if now - c.get('at', now) < 8]
        pending = [dict(c) for c in PLAYER_CMDS if c['id'] > since]
        seq = PLAYER_CMDS[-1]['id'] if PLAYER_CMDS else max(since, 0)
        del PLAYER_CMDS[:-40]           # 只留最近的，防止无限增长
    return jsonify({'commands': pending, 'seq': seq})


@app.route('/api/player/state')
def api_player_state():
    with PLAYER_LOCK:
        state = dict(PLAYER_STATE)
        seq = PLAYER_CMDS[-1]['id'] if PLAYER_CMDS else 0
    age = time.time() - (state.get('ts') or 0)
    state['age'] = round(age, 2)
    state['alive'] = age < 6          # 6 秒没上报就当网页关了
    state['seq'] = seq
    state['cover'] = f"/api/cover/{state['token']}" if state.get('token') else ''
    return jsonify(state)


@app.route('/api/widget/open', methods=['POST'])
def api_widget_open():
    '''网页上那个「桌面小组件」按钮：把桌面小面板叫出来（Windows 上才有）。'''
    if os.name != 'nt':
        return jsonify({'error': '桌面小组件只在 Windows 上跑'}), 400
    vbs = os.path.join(HERE, '启动小组件.vbs')
    if not os.path.exists(vbs):
        return jsonify({'error': '找不到 启动小组件.vbs'}), 404
    try:
        out = subprocess.run(['cscript', '//nologo', vbs], cwd=HERE,
                             capture_output=True, text=True, timeout=30,
                             creationflags=0x08000000)   # CREATE_NO_WINDOW：别闪一下黑框
        text = ((out.stdout or '') + (out.stderr or '')).strip()
    except Exception as err:
        return jsonify({'error': f'启动失败：{err}'}), 500
    opened = 'STARTED' in text
    return jsonify({'ok': True, 'opened': opened,
                    'already': ('ALREADY' in text), 'raw': text[-300:]})


@app.route('/api/player/command', methods=['POST'])
def api_player_command():
    data = request.get_json(force=True, silent=True) or {}
    cmd = str(data.get('cmd') or '')
    if cmd not in ('toggle', 'play', 'pause', 'next', 'prev', 'seek', 'open'):
        return jsonify({'error': '不认识的指令'}), 400
    with PLAYER_LOCK:
        PLAYER_CMD_ID[0] += 1
        PLAYER_CMDS.append({'id': PLAYER_CMD_ID[0], 'cmd': cmd, 'at': time.time(),
                            'value': data.get('value'), 'token': data.get('token') or ''})
    return jsonify({'ok': True, 'id': PLAYER_CMD_ID[0]})


@app.route('/api/download', methods=['POST'])
def api_download():
    data = request.get_json(force=True, silent=True) or {}
    token = data.get('token')
    entry = REGISTRY.get(token)
    if not entry:
        return jsonify({'error': '曲目已过期，请重新搜索'}), 404
    download_id = uuid.uuid4().hex[:16]
    _set_dl(download_id, status='starting', downloaded=0, total=0,
            name=str(entry['song_info'].song_name))
    threading.Thread(target=run_download, args=(download_id, token), daemon=True).start()
    return jsonify({'download_id': download_id})


@app.route('/api/download/<download_id>/progress')
def api_download_progress(download_id):
    @stream_with_context
    def generate():
        yield 'retry: 10000\n\n'
        while True:
            rec = _get_dl(download_id)
            if not rec:
                yield 'event: error\ndata: {"message":"unknown download"}\n\n'
                return
            yield f'event: progress\ndata: {json.dumps(rec, ensure_ascii=False)}\n\n'
            if rec.get('status') in ('done', 'error'):
                return
            time.sleep(0.3)

    return Response(generate(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})


@app.route('/api/file/<download_id>')
def api_file(download_id):
    rec = _get_dl(download_id)
    if not rec or rec.get('status') != 'done' or not rec.get('path'):
        return 'not ready', 404
    path = rec['path']
    return send_from_directory(os.path.dirname(path), os.path.basename(path), as_attachment=True)


@app.route('/api/downloads/history')
def api_hist_list():
    items = [_hist_public(rec) for rec in _hist_read()]
    fav_by_path = {}
    for fav in _fav_read():
        if fav.get('local_path'):
            fav_by_path[os.path.abspath(fav['local_path']).lower()] = fav['id']
    for item in items:
        item['favorite_id'] = fav_by_path.get(os.path.abspath(item['path']).lower(), '')
    return jsonify({'items': items, 'folder': DOWNLOAD_DIR,
                    'total_size': sum(i['size'] for i in items if i['exists'])})


@app.route('/api/downloads/history/<hist_id>/favorite', methods=['POST'])
def api_hist_favorite(hist_id):
    '''收藏一首已经下载好的歌 —— 收藏里放的是本地文件，点开就能放，不会过期。'''
    rec = next((r for r in _hist_read() if r.get('id') == hist_id), None)
    if not rec:
        return jsonify({'error': '这条下载记录不存在'}), 404
    path = rec.get('path') or ''
    if not path or not os.path.exists(path):
        return jsonify({'error': '文件已不在，无法收藏'}), 404

    fav = _fav_from_history(rec)
    items, _ = _fav_ordered(_fav_read())
    for old in items:
        if old.get('key') == fav['key']:
            return jsonify({'ok': True, 'already': True, 'favorite_id': old['id'],
                            'favorite': _fav_public(old), 'count': len(items)})
    fav['order'] = _fav_next_order(items)
    items.append(fav)
    _fav_write(items)
    return jsonify({'ok': True, 'favorite_id': fav['id'],
                    'favorite': _fav_public(fav), 'count': len(items)})


@app.route('/api/downloads/history', methods=['DELETE'])
def api_hist_clear():
    _hist_write([])
    return jsonify({'ok': True})


@app.route('/api/downloads/history/<hist_id>', methods=['DELETE'])
def api_hist_remove(hist_id):
    items = [rec for rec in _hist_read() if rec.get('id') != hist_id]
    _hist_write(items)
    return jsonify({'ok': True})


@app.route('/api/downloads/history/<hist_id>/reveal', methods=['POST'])
def api_hist_reveal(hist_id):
    path = _hist_locate(hist_id)
    if not path:
        return jsonify({'error': '文件已不存在'}), 404
    try:
        subprocess.Popen(f'explorer /select,"{path}"', shell=False)
    except Exception as err:
        return jsonify({'error': str(err)}), 500
    return jsonify({'ok': True})


@app.route('/api/meta')
def api_meta():
    '''前端轮询用：先问缓存，没有就后台去查一次（咪咕优先）。'''
    name = (request.args.get('name') or '').strip()
    singer = (request.args.get('artist') or '').strip()
    if not name:
        return jsonify({'ready': False})
    key, meta = _meta_ensure(name, singer)
    if meta is None:
        return jsonify({'ready': False, 'key': key})
    return jsonify({'ready': True, 'key': key,
                    'cover': bool(meta.get('cover_url')),
                    'lyric': meta.get('lyric') or '',
                    'source': meta.get('source') or ''})


@app.route('/api/meta/cover')
def api_meta_cover():
    key = (request.args.get('k') or '').strip()
    if not key:
        return '', 404
    cover, mime = _meta_cover_bytes(key)
    if not cover:
        return '', 404
    return Response(cover, mimetype=mime or 'image/jpeg',
                    headers={'Cache-Control': 'public, max-age=86400'})


@app.route('/api/downloads/history/<hist_id>/play', methods=['POST'])
def api_hist_play(hist_id):
    '''Hand the local file to the built-in player (no external app).'''
    rec = next((r for r in _hist_read() if r.get('id') == hist_id), None)
    if not rec or not rec.get('path') or not os.path.exists(rec['path']):
        return jsonify({'error': '文件已不存在'}), 404
    song = _hist_local_song(rec)
    token = REGISTRY.add_external(song, rec.get('source'), {}, {})
    _attach_local_art(song, token)
    if not song.cover_url:
        _meta_ensure(song.song_name, song.singers)     # 播放时顺带把封面/歌词查出来
    payload = _track_payload(song, token)
    payload['history_id'] = hist_id
    payload['from_history'] = True
    return jsonify(payload)


@app.route('/api/downloads/history/<hist_id>/cover')
def api_hist_cover(hist_id):
    rec = next((r for r in _hist_read() if r.get('id') == hist_id), None)
    if not rec or not rec.get('path') or not os.path.exists(rec['path']):
        return '', 404
    cover, mime = _local_cover_or_meta(rec['path'], rec.get('song_name', ''),
                                       rec.get('singers', ''))
    if not cover:
        return '', 404
    return Response(cover, mimetype=mime,
                    headers={'Cache-Control': 'public, max-age=86400'})


@app.route('/api/downloads/history/<hist_id>/open', methods=['POST'])
def api_hist_open_external(hist_id):
    '''Escaped path: open with the system's default player.'''
    path = _hist_locate(hist_id)
    if not path:
        return jsonify({'error': '文件已不存在'}), 404
    if not hasattr(os, 'startfile'):
        return jsonify({'error': '云端版本没有桌面，请用播放器里自带播放'}), 400
    try:
        os.startfile(path)          # noqa: only reachable on this Windows box
    except Exception as err:
        return jsonify({'error': str(err)}), 500
    return jsonify({'ok': True})


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    # 0.0.0.0 让同一 Wi-Fi 下的手机也能访问（iPhone 用「添加到主屏幕」当应用用）
    host = os.environ.get('HOST', '0.0.0.0')
    print(f'\n  🎵  Music player running at  http://127.0.0.1:{port}\n')
    for ip in _lan_ips():
        print(f'  📱  手机同一 Wi-Fi 访问： http://{ip}:{port}\n')
    app.run(host=host, port=port, threaded=True, debug=False)
