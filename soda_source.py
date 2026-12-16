# -*- coding: utf-8 -*-
'''汽水音乐 (Qishui / Luna) source.

Why this module exists: the musicdl build we ship has a `SodaMusicClient` that
talks to the Android `api.qishui.com/luna/search/track` endpoint. That endpoint
now answers `200` with a *zero-length* body unless the request carries the app's
signature headers (X-Argus / a_bogus), so the built-in client silently returns
nothing. Verified on this machine: same URL, any UA / any cookie, always empty.

Two doors are still open anonymously, and this module uses them:

  * search  -- GET api.qishui.com/luna/pc/search/all  (PC web params, no login)
  * stream  -- GET music.douyin.com/qishui/share/track?track_id=...
               The share page embeds `_ROUTER_DATA`, whose
               `loaderData.track_page.audioWithLyricsOption` carries the direct
               AAC-in-MP4 stream URL, plus `encrypt` / `duration` / `coverURL`.

Tracks flagged `encrypt=True` are dropped: they need the client's play_auth key
to decrypt, which anonymous requests never get.
'''
import json
import re
import time
import requests
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor

SODA_UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
           '(KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36')
SODA_PAGE_UA = ('Mozilla/5.0 (iPhone; CPU iPhone OS 16_6 like Mac OS X) '
                'AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.6 Mobile/15E148 Safari/604.1')

SEARCH_API = 'https://api.qishui.com/luna/pc/search/all'
SHARE_PAGE = 'https://music.douyin.com/qishui/share/track?track_id='

# The PC web client's own query shape. `app_name=luna` + `device_platform=web`
# is what makes the endpoint answer; the Android shape returns an empty body.
WEB_PARAMS = {
    'aid': '386088', 'device_platform': 'web', 'channel': 'pc_web', 'app_name': 'luna',
    'version_name': '3.5.2', 'version_code': '30050200',
    'device_id': '3753066532709850', 'iid': '3753066532713946', 'fp': '3753066532709850',
    'region': 'cn', 'geo_region': 'cn', 'os_region': 'cn', 'sim_region': '',
    'tz_name': 'Asia/Shanghai', 'ac': 'wifi', 'build_mode': 'master', 'cdid': '',
    'device_type': 'Windows', 'os_version': 'Windows 10',
}


def _human_size(n):
    try:
        n = float(n)
    except (TypeError, ValueError):
        return ''
    for unit in ('B', 'KB', 'MB', 'GB'):
        if n < 1024 or unit == 'GB':
            return f'{n:.0f}{unit}' if unit == 'B' else f'{n:.1f}{unit}'
        n /= 1024.0
    return ''


def _mmss(seconds):
    try:
        seconds = int(float(seconds))
    except (TypeError, ValueError):
        return ''
    return f'{seconds // 60:02d}:{seconds % 60:02d}'


class SodaClient:
    '''Duck-typed stand-in for a musicdl source client: same `source` attribute,
    same `_constructsearchurls` / `_search` entry points, same header attrs, so
    the rest of the server needs no special-casing.'''

    source = 'SodaMusicClient'
    default_search_headers = {'User-Agent': SODA_UA}
    default_search_cookies = {}
    default_download_headers = {'User-Agent': SODA_UA, 'Referer': 'https://music.douyin.com/'}
    default_download_cookies = {}

    def __init__(self, size=8, timeout=12, workers=6):
        self.size = size
        self.timeout = timeout
        self.workers = workers
        self.session = requests.Session()

    # -- musicdl-compatible surface -----------------------------------------
    def _constructsearchurls(self, keyword='', rule=None, request_overrides=None):
        # one page is enough; the "url" slot just carries the keyword
        return [keyword]

    def _search(self, keyword='', search_url='', request_overrides=None,
                song_infos=None, progress=None, **kwargs):
        bucket = song_infos if isinstance(song_infos, list) else []
        try:
            tracks = self.search_tracks(keyword)
        except Exception:
            return bucket
        if not tracks:
            return bucket
        # resolve a few extra, since dead / encrypted ones get dropped
        tracks = tracks[:max(self.size + 4, 6)]
        bucket.extend(self.resolve_many(tracks)[:self.size])
        return bucket

    # -- search -------------------------------------------------------------
    def search_tracks(self, keyword, limit=20):
        '''`/luna/pc/search/all` groups hits into tracks / artists / albums / …
        The tracks group is paged via `next_cursor`, so keep walking it until we
        have enough (or the group says there is no more).'''
        tracks, seen, cursor, search_id = [], set(), 0, str(__import__('uuid').uuid4())
        for _ in range(3):
            params = dict(WEB_PARAMS)
            params.update({'q': keyword, 'cursor': cursor, 'search_id': search_id,
                           'search_method': 'input'})
            resp = self.session.get(SEARCH_API, params=params, timeout=self.timeout,
                                    headers={'User-Agent': SODA_UA, 'Accept': 'application/json',
                                             'Referer': 'https://music.douyin.com/'})
            resp.raise_for_status()
            data = resp.json()

            group, next_cursor, has_more = None, None, False
            for g in data.get('result_groups') or []:
                items = g.get('data') or []
                if any(isinstance((it.get('entity') or {}).get('track'), dict) for it in items):
                    group = g
                    next_cursor = g.get('next_cursor')
                    has_more = bool(g.get('has_more'))
                    break
            if group is None:
                break

            for item in group.get('data') or []:
                track = (item.get('entity') or {}).get('track')
                if not isinstance(track, dict):
                    continue
                tid = str(track.get('id') or '')
                if not tid or tid in seen:
                    continue
                seen.add(tid)
                artists = [a.get('name') for a in (track.get('artists') or []) if isinstance(a, dict)]
                album = track.get('album') or {}
                cover = ((album.get('url_cover') or {}).get('urls') or [''])[0]
                stats = track.get('stats') or {}
                tracks.append({
                    'id': tid,
                    'name': str(track.get('name') or '').strip(),
                    'artists': [a for a in artists if a],
                    'album': str(album.get('name') or ''),
                    'duration_ms': int(track.get('duration') or 0),
                    'cover': cover,
                    # 汽水不公开播放量，收藏数是它唯一给出的热度数字
                    'collected': int(stats.get('count_collected') or 0),
                })
                if len(tracks) >= limit:
                    return tracks
            if not has_more or next_cursor in (None, '', cursor):
                break
            cursor = next_cursor
        return tracks

    # -- resolve stream -----------------------------------------------------
    def _resolve_one(self, track):
        try:
            resp = self.session.get(SHARE_PAGE + track['id'], timeout=self.timeout,
                                    headers={'User-Agent': SODA_PAGE_UA})
            resp.raise_for_status()
            match = re.search(r'_ROUTER_DATA\s*=\s*(\{[\s\S]*?\});', resp.text)
            if not match:
                return None
            page = (json.loads(match.group(1)).get('loaderData') or {}).get('track_page') or {}
            opt = page.get('audioWithLyricsOption') or {}
            url = opt.get('url')
            if not isinstance(url, str) or not url.startswith('http'):
                return None
            if str(opt.get('encrypt')).lower() == 'true':
                return None  # needs the client's play_auth to decrypt

            size = 0
            try:
                probe = self.session.get(url, headers={'User-Agent': SODA_UA, 'Range': 'bytes=0-1'},
                                         timeout=self.timeout)
                if probe.status_code not in (200, 206):
                    return None
                content_range = probe.headers.get('Content-Range') or ''
                m = re.search(r'/(\d+)$', content_range)
                if m:
                    size = int(m.group(1))
            except Exception:
                return None

            duration = opt.get('duration') or track['duration_ms'] / 1000.0
            name = str(opt.get('trackName') or track['name'])
            artist = str(opt.get('artistName') or ', '.join(track['artists']))
            return SimpleNamespace(
                source=self.source,
                song_name=name,
                singers=artist,
                album=str(track['album'] or ''),
                ext='m4a',
                file_size=_human_size(size),
                file_size_bytes=size,
                duration_s=int(float(duration or 0)),
                duration=_mmss(duration),
                cover_url=str(opt.get('coverURL') or track['cover'] or ''),
                lyric='',
                identifier=track['id'],
                download_url=url,
                download_url_status={'status': 'ok'},
                raw_data={'track_id': track['id'], 'play_level': opt.get('group_playable_level'),
                          'count_collected': track.get('collected', 0)},
            )
        except Exception:
            return None

    def resolve_many(self, tracks):
        if not tracks:
            return []
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            results = list(pool.map(self._resolve_one, tracks))
        return [r for r in results if r is not None]


# one shared instance (keeps the HTTP session warm across searches)
SODA = SodaClient()
