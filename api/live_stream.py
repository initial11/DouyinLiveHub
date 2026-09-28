# -*- coding: utf-8 -*-
"""面板实时流:reflow 取 FLV 地址 + 本机代理转发(浏览器 flv.js 播放)。
挂载:app.py 里 from api.live_stream import register_live_stream; register_live_stream(app)
"""
import time
import threading
import requests
from flask import jsonify, request, Response, render_template
from utils.logger import get_logger

logger = get_logger('live_stream')

_UA = 'com.ss.android.ugc.aweme/110801'
# 流地址缓存:(live_id -> (expire_ts, url))
_url_cache = {}
_cache_lock = threading.Lock()


def _get_stream_info(live_id):
    """与 face_monitor 同款取流逻辑:reflow 优先,enter 回退。返回 (url, w, h)。"""
    try:
        from crawler.fetcher import _cache_get_room_id
        rid = _cache_get_room_id(str(live_id))
        if rid:
            url = ('https://webcast.amemv.com/webcast/room/reflow/info/'
                   '?type_id=0&live_id=1&version_code=99.9.9&app_id=1128'
                   f'&room_id_str={rid}&room_id={rid}')
            resp = requests.get(url, timeout=(3, 5), headers={'User-Agent': _UA})
            if resp.text:
                room = ((resp.json() or {}).get('data') or {}).get('room') or {}
                if room.get('status') == 2:
                    su = room.get('stream_url') or {}
                    flv = su.get('flv_pull_url') or {}
                    u = (flv.get('FULL_HD1') or flv.get('HD1') or flv.get('SD1') or flv.get('SD2') or '')
                    extra = su.get('extra') or {}
                    if u:
                        return u, int(extra.get('width') or 0), int(extra.get('height') or 0)
    except Exception as e:
        logger.warning(f'reflow 取流失败 {live_id}: {e}')
    try:
        from crawler.fetcher import DouyinLiveWebFetcher
        f = DouyinLiveWebFetcher(live_id=live_id)
        f._ENTER_API_MAX_RETRIES = 1
        data = f._fetch_room_info_from_enter_api()
        if not data or data.get('room_status') != 0:
            return None, 0, 0
        su = data.get('web_stream_url') or {}
        flv = su.get('flv_pull_url') or {}
        url = (flv.get('FULL_HD1') or flv.get('HD1') or flv.get('SD1') or '')
        extra = su.get('extra') or {}
        if url:
            return url, int(extra.get('width') or 0), int(extra.get('height') or 0)
    except Exception as e:
        logger.warning(f'enter 取流失败 {live_id}: {e}')
    return None, 0, 0


def register_live_stream(app):
    from functools import wraps

    def _login_required(fn):
        @wraps(fn)
        def wrapper(*a, **kw):
            from flask import session
            if not session.get('authenticated'):
                return jsonify({'error': 'unauthorized'}), 401
            return fn(*a, **kw)
        return wrapper

    @app.route('/api/live-stream/resolve/<live_id>')
    @_login_required
    def resolve(live_id):
        """解析直播流地址(60s 缓存,直播中才返回)。"""
        now = time.time()
        with _cache_lock:
            hit = _url_cache.get(str(live_id))
            if hit and hit[0] > now:
                return jsonify({'live': True, 'url': '/api/live-stream/proxy/' + live_id,
                                'width': hit[2] if len(hit) > 2 else 0,
                                'height': hit[3] if len(hit) > 3 else 0})
        u, w, h = _get_stream_info(live_id)
        if not u:
            with _cache_lock:
                _url_cache.pop(str(live_id), None)
            return jsonify({'live': False})
        with _cache_lock:
            _url_cache[str(live_id)] = (now + 60, u, w, h)
        return jsonify({'live': True, 'url': '/api/live-stream/proxy/' + live_id, 'width': w, 'height': h})

    @app.route('/api/live-stream/proxy/<live_id>')
    @_login_required
    def proxy(live_id):
        """FLV 流代理:requests 流式转发,断流即止。Range 不支持(直播流无意义)。"""
        now = time.time()
        with _cache_lock:
            hit = _url_cache.get(str(live_id))
        u = hit[1] if (hit and hit[0] > now) else None
        if not u:
            u, _, _ = _get_stream_info(live_id)
            if not u:
                return jsonify({'error': 'not live'}), 404
            with _cache_lock:
                _url_cache[str(live_id)] = (now + 60, u)
        try:
            upstream = requests.get(u, stream=True, timeout=(5, 30),
                                    headers={'User-Agent': _UA})
        except Exception as e:
            logger.warning(f'流代理连接失败 {live_id}: {e}')
            return jsonify({'error': 'upstream error'}), 502

        def gen():
            try:
                for chunk in upstream.iter_content(chunk_size=8192):
                    if chunk:
                        yield chunk
            finally:
                try:
                    upstream.close()
                except Exception:
                    pass

        return Response(gen(), content_type='video/x-flv')

    @app.route('/api/live-stream/page/<live_id>')
    def stream_page(live_id):
        """返回 flv.js(本地化,无 CDN 依赖)"""
        from flask import send_from_directory
        import os
        d = os.path.dirname(os.path.abspath(__file__))
        return send_from_directory(os.path.join(d, 'static_lib'), 'mpegts.js')
