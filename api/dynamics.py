# -*- coding: utf-8 -*-
"""小程序「动态」页数据源：微博 / 抖音博主作品动态。

数据源
- 微博: weibo.com PC ajax 接口（需 weibo_cookie 登录 Cookie；m.weibo.cn 在机房 IP
  下有 432 风控 + WAP SSO 壳页，不可用）
- 抖音: 站内作品接口 /aweme/v1/web/aweme/post/，复用 crawler 的 a_bogus 签名、
  DOUYIN_COOKIE 与会话；主播 sec_uid 通过直播间 enter 接口解析并长期缓存。

关注账号配置: data/dynamics_config.json
  {
    "weibo": [{"uid": "微博数字UID", "name": "显示名(可省略)"}],
    "weibo_cookie": "SUB=...（可选，微博登录 Cookie，被 432 拦截时配置）",
    "douyin": {"use_rooms": true, "extra": [{"live_id": "web_rid", "name": "可选"}]}
  }
微博列表为空时接口返回 configured=false，前端展示「未配置」提示。

缓存: data/dynamics_cache.json，按 账号:平台 维度缓存，避免每次进页面都打抖音。
"""

import html
import json
import os
import re
import threading
import time
import urllib.parse
from datetime import datetime

import requests
from flask import Blueprint, request

import config
from utils.logger import get_logger

logger = get_logger("dynamics")

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, 'data')
CONFIG_PATH = os.path.join(DATA_DIR, 'dynamics_config.json')
CACHE_PATH = os.path.join(DATA_DIR, 'dynamics_cache.json')

WEIBO_TTL = 300          # 微博缓存 5 分钟
DOUYIN_TTL = 600         # 抖音作品缓存 10 分钟（签名请求成本高）
SEC_UID_TTL = 30 * 24 * 3600   # sec_uid 解析结果缓存 30 天
MAX_PER_ACCOUNT = 20

_STORE_LOCK = threading.Lock()

DEFAULT_CONFIG = {
    'weibo': [],
    'douyin': {'use_rooms': True, 'extra': []},
}

UA_PC = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
         "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0")
UA_MOBILE = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
             "AppleScript/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1")


def _now():
    return time.time()


def _review_text(s):
    """审核模式：动态页不下发帖子文字（data/review_mode.flag 存在时置空）。"""
    try:
        import os as _os
        if _os.path.exists(_os.path.join(_os.path.dirname(_os.path.dirname(
                _os.path.abspath(__file__))), 'data', 'review_mode.flag')):
            return ''
    except Exception:
        pass
    return s


def strip_review_items(items):
    """审核模式：批量置空帖子文字（供接口层在缓存返回后调用，令开关即时生效）。"""
    try:
        import os as _os
        if _os.path.exists(_os.path.join(_os.path.dirname(_os.path.dirname(
                _os.path.abspath(__file__))), 'data', 'review_mode.flag')):
            for it in (items or []):
                it['text'] = ''
    except Exception:
        pass
    return items


def _load_config():
    try:
        with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
            cfg = json.load(f)
    except Exception:
        return dict(DEFAULT_CONFIG)
    merged = dict(DEFAULT_CONFIG)
    if isinstance(cfg.get('weibo'), list):
        merged['weibo'] = cfg['weibo']
    if isinstance(cfg.get('weibo_cookie'), str):
        merged['weibo_cookie'] = cfg['weibo_cookie'].strip()
    if isinstance(cfg.get('douyin'), dict):
        merged['douyin'] = cfg['douyin']
    return merged


def _load_cache():
    try:
        with open(CACHE_PATH, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return {}


def _save_cache(cache):
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = CACHE_PATH + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(cache, f, ensure_ascii=False)
        os.replace(tmp, CACHE_PATH)
    except Exception as e:
        logger.warning(f"写入动态缓存失败: {e}")


def _ok(data=None):
    return {'code': 0, 'data': data or {}}


def _fail(code=1, msg='error'):
    return {'code': code, 'msg': msg}


# ---------------------------------------------------------------------------
# 微博
# ---------------------------------------------------------------------------

_WEIBO_TIME_PATTERNS = [
    ('刚刚', 0),
    ('分钟前', 60),
    ('小时前', 3600),
    ('天前', 86400),
]


def _parse_weibo_time(text):
    """m.weibo.cn 的时间串：最近的是 'x分钟前'，更早的是 'EEE MMM dd HH:mm:ss Z yyyy'。"""
    text = (text or '').strip()
    now = _now()
    if not text:
        return None
    for keyword, unit in _WEIBO_TIME_PATTERNS:
        if keyword in text:
            if unit == 0:
                return now
            m = re.search(r'(\d+)', text)
            if m:
                return now - int(m.group(1)) * unit
    try:
        dt = datetime.strptime(text, '%a %b %d %H:%M:%S %z %Y')
        return dt.timestamp()
    except Exception:
        return None


def _strip_weibo_html(text):
    text = (text or '').replace('<br />', '\n').replace('<br/>', '\n')
    text = re.sub(r'<[^>]+>', '', text)
    return html.unescape(text).strip()


def _weibo_proxies():
    """微博请求跟随全局代理配置。

    m.weibo.cn 对机房 IP 有 432 风控（aio-dynamic-push 同样默认走代理池），
    因此改用 weibo.com PC 版 ajax 接口 + 登录 Cookie（weibo_cookie）。
    """
    try:
        return config.get_proxy_config()
    except Exception:
        return None


def fetch_weibo_user(uid, display_name='', cookie=''):
    """拉取单个微博用户最新动态（weibo.com PC ajax 接口），返回 (items, error)。

    说明：
    - m.weibo.cn container API 在机房 IP 下返回 432，带登录 Cookie 也要求
      WAP SSO 握手（纯 JS 壳页，服务端无法完成），故弃用；
    - PC 接口 /ajax/statuses/mymblog 直接接受 weibo.com 登录 Cookie，
      返回 text_raw 免清洗正文、created_at 标准格式；
    - 置顶帖过滤字段与 aio-dynamic-push 一致（isTop=1 / mblogtype==2）。
    """
    if not cookie:
        return [], '微博未配置 weibo_cookie（weibo.com 登录 Cookie），无法拉取动态'
    try:
        resp = requests.get(
            'https://weibo.com/ajax/statuses/mymblog',
            params={'uid': str(uid), 'page': '1', 'feature': '0'},
            headers={
                'user-agent': UA_PC,
                'cookie': cookie,
                'referer': f'https://weibo.com/u/{uid}',
                'accept': 'application/json, text/plain, */*',
                'x-requested-with': 'XMLHttpRequest',
            },
            timeout=(4, 10),
            proxies=_weibo_proxies(),
        )
        if resp.status_code in (432, 461, 466):
            return [], f'微博风控拦截(HTTP {resp.status_code})：Cookie 失效或 IP 被限制，可尝试在 .env 启用代理'
        if resp.status_code == 302 or 'passport.weibo.com' in (resp.headers.get('Location') or ''):
            return [], '微博登录已失效，请更新 dynamics_config.json 中的 weibo_cookie'
        try:
            body = resp.json()
        except Exception:
            return [], '微博返回非 JSON（可能登录失效），请更新 weibo_cookie'
        if body.get('ok') not in (1, '1'):
            return [], f'微博接口返回异常(ok={body.get("ok")})，Cookie 可能已过期'
        mblogs = ((body.get('data') or {}).get('list')) or []
        items = []
        for mb in mblogs:
            if not mb:
                continue
            # 跳过置顶微博（isTop / mblogtype==2），与 aio-dynamic-push 一致
            if mb.get('isTop') == 1 or mb.get('mblogtype') == 2 or mb.get('isTop') is True:
                continue
            user = mb.get('user') or {}
            name = display_name or user.get('screen_name') or '微博用户'
            avatar = (user.get('avatar_large') or user.get('profile_image_url')
                      or user.get('avatar_hd') or '')
            avatar = avatar.replace('/50/', '/180/')
            ts = _parse_weibo_time(mb.get('created_at'))
            # PC 接口的 text_raw 是纯文本；text 是 HTML 版兜底
            text = mb.get('text_raw') or _strip_weibo_html(mb.get('text'))
            pics = []
            # PC 接口的图片在 pic_infos（键为 pic_id）；pic_ids 保证取图顺序
            pic_infos = mb.get('pic_infos') or {}
            for pid in (mb.get('pic_ids') or list(pic_infos.keys()))[:9]:
                info = pic_infos.get(pid) or {}
                url = ((info.get('large') or info.get('mw2000') or info.get('original')
                        or info.get('largest') or {}).get('url'))
                if url:
                    pics.append(url)
            if not pics:
                # 兜底：旧结构的 pics 数组
                for p in (mb.get('pics') or [])[:9]:
                    url = (p.get('large') or {}).get('url') or p.get('url')
                    if url:
                        pics.append(url)
            mblog_id = str(mb.get('id') or mb.get('mblogid') or len(items))
            items.append({
                'id': 'wb_' + mblog_id,
                'platform': 'weibo',
                'author': name,
                'avatar': avatar,
                'ts': ts or 0,
                'time': datetime.fromtimestamp(ts).strftime('%m-%d %H:%M') if ts else '',
                'text': _review_text(text),
                'images': pics,
                'url': ('https://weibo.com/' + str(user.get('id') or uid) + '/' + str(mb.get('mblogid')))
                       if mb.get('mblogid') else ('https://weibo.com/u/' + str(uid)),
            })
        return items, None
    except Exception as e:
        return [], f"微博请求失败: {e}"


# ---------------------------------------------------------------------------
# 抖音
# ---------------------------------------------------------------------------

_douyin_fetchers = {}
_douyin_fetcher_lock = threading.Lock()


def _get_douyin_fetcher(live_id):
    """按房间号复用 DouyinLiveWebFetcher 的会话 / Cookie / a_bogus 签名能力（不启动监控线程）。

    enter/作品接口都会用实例的 live_id 拼 web_rid，必须按房间各建一个实例；
    Cookie 在管理面板更新后（config.DOUYIN_COOKIE 变化）需重建实例以生效。
    """
    with _douyin_fetcher_lock:
        f = _douyin_fetchers.get(live_id)
        # 作品检测固定用主 Cookie（2026-09-13 用户指定）：不随房间路由，首页账号作品也走主 cookie
        cookie = (config.DOUYIN_COOKIE or '').strip()
        if f is not None and getattr(f, '_dynamics_cookie', None) != cookie:
            f = None
        if f is None:
            from crawler.fetcher import DouyinLiveWebFetcher
            f = DouyinLiveWebFetcher(live_id, douyin_cookie=cookie)
            f._dynamics_cookie = cookie
            _douyin_fetchers[live_id] = f
        return f


def _douyin_ms_token():
    from crawler.fetcher import generateMsToken
    return generateMsToken()


def _parse_hhmm_seconds(ts):
    if not ts:
        return ''
    try:
        return datetime.fromtimestamp(int(ts)).strftime('%m-%d %H:%M')
    except Exception:
        return ''


def _resolve_sec_uid(live_id, fetcher, cache, cache_key):
    """通过直播间 enter 接口解析主播 sec_uid（带长期缓存）。"""
    cached = cache.get(cache_key)
    if cached and cached.get('ts', 0) + SEC_UID_TTL > _now() and cached.get('sec_uid'):
        return cached['sec_uid'], None
    try:
        data = fetcher._fetch_room_info_from_enter_api()
        user = (data or {}).get('user') or {}
        sec_uid = user.get('sec_uid') or (((data or {}).get('room') or {}).get('owner') or {}).get('sec_uid')
        if not sec_uid:
            return None, 'enter 接口未返回 sec_uid'
        cache[cache_key] = {'sec_uid': sec_uid, 'ts': _now()}
        _save_cache(cache)
        return sec_uid, None
    except Exception as e:
        return None, f'sec_uid 解析失败: {e}'


# N1 反向隧道探测缓存：127.0.0.1:7891 = N1 tinyproxy（家宽出口），60s 探测一次
_HOME_TUNNEL = {'checked_at': 0.0, 'available': False}


def _home_tunnel_proxies():
    """N1 反向隧道在线时返回家宽出口代理，否则 None（直连）。探测结果缓存 60 秒。"""
    import socket
    now = time.time()
    if now - _HOME_TUNNEL['checked_at'] > 60:
        sock = socket.socket()
        sock.settimeout(1.5)
        try:
            sock.connect(('172.20.0.1', 7891))
            _HOME_TUNNEL.update(available=True)
        except OSError:
            _HOME_TUNNEL.update(available=False)
        finally:
            sock.close()
        _HOME_TUNNEL['checked_at'] = now
    if _HOME_TUNNEL['available']:
        return {'http': 'socks5h://172.20.0.1:7891', 'https': 'socks5h://172.20.0.1:7891'}
    return None


def fetch_douyin_posts(live_id, display_name, avatar, cache):
    """拉取单个抖音博主最新作品，返回 (items, error)。"""
    fetcher = _get_douyin_fetcher(live_id)
    sec_key = 'secuid:' + str(live_id)
    sec_uid, err = _resolve_sec_uid(live_id, fetcher, cache, sec_key)
    if not sec_uid:
        return [], err

    params = {
        'device_platform': 'webapp',
        'aid': '6383',
        'channel': 'channel_pc_web',
        'sec_user_id': sec_uid,
        'max_cursor': '0',
        'locate_query': 'false',
        'show_live_replay_strategy': '1',
        'need_all_list_categories': '0',
        'count': str(MAX_PER_ACCOUNT),
        'version_code': '170400',
        'version_name': '17.4.0',
        'cookie_enabled': 'true',
        'platform': 'PC',
        'downlink': '10',
        'effective_type': '4g',
        'round_trip_time': '50',
    }
    try:
        a_bogus = fetcher.get_a_bogus(params)
        url = 'https://www.douyin.com/aweme/v1/web/aweme/post/?' + urllib.parse.urlencode(params) \
            + '&a_bogus=' + str(a_bogus)
        headers = fetcher._headers_with_cookie({'msToken': _douyin_ms_token()})
        headers.update({'Referer': f'https://www.douyin.com/user/{sec_uid}?showTab=post'})
        # N1 反向隧道在线时走家宽出口（机房直连被 ArgusSecurityPlugin 403）
        proxies = _home_tunnel_proxies()
        resp = fetcher.session.get(url, headers=headers,
                                   timeout=(6, 15) if proxies else (4, 8),
                                   proxies=proxies)
        if resp.status_code == 200 and not resp.text:
            return [], '抖音返回空响应：需要有效 DOUYIN_COOKIE 或在 .env 配置代理'
        body = resp.json()
        aweme_list = body.get('aweme_list') or []
        items = []
        for aw in aweme_list:
            aw_id = aw.get('aweme_id') or ''
            images = []
            for img in (aw.get('images') or [])[:9]:
                urls = (img or {}).get('url_list') or []
                if urls:
                    images.append(urls[0])
            if not images:
                video = aw.get('video') or {}
                cover = (video.get('cover') or video.get('dynamic_cover') or {}).get('url_list') or []
                if cover:
                    images.append(cover[0])
            create_time = aw.get('create_time')
            items.append({
                'id': 'dy_' + str(aw_id),
                'platform': 'douyin',
                'author': display_name or ((aw.get('author') or {}).get('nickname')) or '抖音用户',
                'avatar': avatar or ((aw.get('author') or {}).get('avatar_thumb', {}) or {}).get('url_list', [''])[0],
                'ts': int(create_time or 0),
                'time': _parse_hhmm_seconds(create_time),
                'text': _review_text((aw.get('desc') or '').strip()),
                'images': images,
                'url': aw.get('share_url') or '',
            })
        return items, None
    except Exception as e:
        return [], f'抖音作品接口请求失败: {e}'


def _reflow_owner_profile(live_id):
    """资料接口被限流时的头像兜底：reflow 接口（amemv 域，独立限流桶，
    免 a_bogus 签名免 Cookie）从 room.owner 提取昵称/头像/粉丝数。

    背景：www.douyin.com 资料接口在机房 IP 下有域级限流（HTTP 200 空响应），
    新添加房间时若恰好处于限流窗口，头像会一直缺失；reflow 实测长期健康，
    且直播间 owner 对象自带头像与昵称。头像统一升级到 720x720。失败返回 None。
    """
    try:
        from crawler.fetcher import _cache_get_room_id
        rid = _cache_get_room_id(str(live_id))
        if not rid:
            return None
        url = ('https://webcast.amemv.com/webcast/room/reflow/info/'
               '?type_id=0&live_id=1&version_code=99.9.9&app_id=1128'
               f'&room_id_str={rid}&room_id={rid}')
        resp = requests.get(url, timeout=(3, 4),
                            headers={'User-Agent': 'com.ss.android.ugc.aweme/110801'})
        if not resp.text:
            return None
        room = (resp.json().get('data') or {}).get('room') or {}
        owner = room.get('owner') or {}
        if not owner:
            return None
        avatar = ''
        for key in ('avatar_medium', 'avatar_thumb'):
            urls = (owner.get(key) or {}).get('url_list') or []
            if urls:
                avatar = urls[0].replace('/100x100/', '/720x720/')
                break
        nickname = owner.get('nickname') or ''
        if not avatar and not nickname:
            return None
        return {
            'sec_uid': str(owner.get('sec_uid') or ''),
            'nickname': nickname,
            'avatar': avatar,
            'follower_count': (owner.get('follow_info') or {}).get('follower_count'),
        }
    except Exception:
        return None


def _fetch_anchor_profile(live_id):
    """主播资料（用户资料接口，a_bogus 签名）：昵称 / 头像 / 粉丝数。失败返回 None。

    链路：enter 接口解析 sec_uid -> /aweme/v1/web/user/profile/other/。
    enter 接口的 user 对象不含粉丝数、头像也经常缺失（follow_info 只是关注状态码），
    昵称/头像/粉丝数统一从资料接口获取。
    """
    try:
        fetcher = _get_douyin_fetcher(str(live_id))
        cache = _load_cache()
        sec_uid, _err = _resolve_sec_uid(live_id, fetcher, cache, 'secuid:' + str(live_id))
        if not sec_uid:
            return None
        params = {
            'device_platform': 'webapp',
            'aid': '6383',
            'channel': 'channel_pc_web',
            'sec_user_id': sec_uid,
            'max_screen_width': '1920',
            'uuid': '6898563592346664002',
            'version_code': '170400',
            'version_name': '17.4.0',
            'cookie_enabled': 'true',
            'platform': 'PC',
            'downlink': '10',
            'effective_type': '4g',
            'round_trip_time': '50',
        }
        a_bogus = fetcher.get_a_bogus(params)
        url = 'https://www.douyin.com/aweme/v1/web/user/profile/other/?' \
            + urllib.parse.urlencode(params) + '&a_bogus=' + str(a_bogus)
        headers = fetcher._headers_with_cookie({'msToken': _douyin_ms_token()})
        headers['Referer'] = f'https://www.douyin.com/user/{sec_uid}'
        resp = fetcher.session.get(url, headers=headers, timeout=(4, 8))
        if resp.status_code != 200 or not resp.text:
            # 资料接口域级限流（200 空响应）：走 reflow 兜底拿昵称/头像
            return _reflow_owner_profile(live_id)
        user = (resp.json() or {}).get('user') or {}
        if not user:
            return _reflow_owner_profile(live_id)
        avatar = ''
        for key in ('avatar_medium', 'avatar_larger', 'avatar_thumb'):
            urls = (user.get(key) or {}).get('url_list') or []
            if urls:
                avatar = urls[0]
                break
        return {
            'sec_uid': sec_uid,
            'nickname': user.get('nickname') or '',
            'avatar': avatar,
            'follower_count': user.get('follower_count'),
        }
    except Exception as e:
        logger.warning(f"获取主播资料失败({live_id}): {e}")
        return None


def get_anchor_fansclub_total(live_id, fetcher=None):
    """主播粉丝团总人数（供场次起止记录，计算新增粉丝团）。失败返回 None。

    链路：enter 解析 sec_uid -> webcast/user/profile/（登录cookie）读 fans_club.total_fans_count。
    """
    try:
        from config import DOUYIN_COOKIE
        cookie = (DOUYIN_COOKIE or '').strip()[:2000]
        fetcher = fetcher or _get_douyin_fetcher(str(live_id))
        cache = _load_cache()
        sec_uid, _err = _resolve_sec_uid(str(live_id), fetcher, cache, 'secuid:' + str(live_id))
        if not sec_uid:
            return None
        r = requests.get('https://live.douyin.com/webcast/user/profile/',
            params={'aid': '6383', 'device_platform': 'web',
                    'sec_target_uid': sec_uid, 'sec_anchor_id': sec_uid},
            headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                     'Referer': 'https://www.douyin.com/', 'Cookie': cookie},
            timeout=(3, 8))
        up = ((r.json() or {}).get('data') or {}).get('user_profile') or {}
        total = (up.get('fans_club') or {}).get('total_fans_count')
        return int(total) if total is not None else None
    except Exception:
        return None


def get_anchor_follower_count(live_id):
    """获取主播当前粉丝数（供场次起止记录，计算新增粉丝）。失败返回 None。"""
    profile = _fetch_anchor_profile(live_id)
    fc = profile.get('follower_count') if profile else None
    return int(fc) if fc else None


def get_anchor_avatar(live_id):
    """获取主播当前头像（高清，资料接口）。失败返回 ''。"""
    profile = _fetch_anchor_profile(live_id)
    return (profile.get('avatar') or '') if profile else ''


def _get_douyin_targets(data_service):
    """抖音目标账号：仅首页三个主播（与 mini_program.HOME_STREAMER_IDS 同源）。

    默认 only_home=True 只采集首页名单内的监控房间；名单外房间不采集。
    dynamics_config.json 的 douyin.extra 可追加名单外账号。
    """
    from api.mini_program import HOME_STREAMER_IDS
    cfg = _load_config().get('douyin') or {}
    only_home = cfg.get('only_home', True)
    targets = []
    seen = set()

    def _add(live_id, name='', avatar=''):
        live_id = str(live_id or '').strip()
        if not live_id or live_id in seen:
            return
        seen.add(live_id)
        targets.append({'live_id': live_id, 'name': name or live_id, 'avatar': avatar or ''})

    if cfg.get('use_rooms', True) and data_service is not None:
        try:
            rooms = data_service.list_live_rooms(include_archived=False) or []
            for r in rooms:
                if getattr(r, 'archived_at', None) or getattr(r, 'status', '') == 'archived':
                    continue
                if only_home and str(r.live_id) not in HOME_STREAMER_IDS:
                    continue
                _add(r.live_id, r.anchor_name, getattr(r, 'avatar_url', '') or '')
        except Exception as e:
            logger.warning(f"读取监控房间失败: {e}")
    for extra in (cfg.get('extra') or []):
        if isinstance(extra, dict):
            _add(extra.get('live_id'), extra.get('name', ''), extra.get('avatar', ''))
        elif isinstance(extra, str):
            _add(extra)
    return targets


def _get_cached_items(cache, key, ttl, fetch_fn):
    """读缓存；过期/缺失则现场抓取并写回。返回 (items, updated_at, error)。"""
    with _STORE_LOCK:
        cached = cache.get(key)
        if cached and cached.get('ts', 0) + ttl > _now():
            return cached.get('items') or [], cached.get('ts'), None
        items, error = fetch_fn()
        if items and not error:
            cache[key] = {'ts': _now(), 'items': items}
            _save_cache(cache)
            return items, cache[key]['ts'], None
        if items and error:
            # 部分成功：仍更新缓存，同时把错误带给前端
            cache[key] = {'ts': _now(), 'items': items}
            _save_cache(cache)
            return items, cache[key]['ts'], error
        if cached and cached.get('items'):
            # 拉取失败时回退到过期缓存
            return cached.get('items') or [], cached.get('ts'), error
        return [], None, error


def init_dynamics_api(data_service, room_manager=None):
    bp = Blueprint('dynamics', __name__, url_prefix='/api')

    @bp.route('/mini-program/dynamics', methods=['GET'])
    def mini_program_dynamics():
        """动态页数据源。query: platform=weibo|douyin, limit。"""
        platform = (request.args.get('platform') or 'douyin').strip().lower()
        try:
            limit = max(1, min(int(request.args.get('limit', 30) or 30), 50))
        except (TypeError, ValueError):
            limit = 30

        cfg = _load_config()
        cache = _load_cache()

        if platform == 'weibo':
            accounts = cfg.get('weibo') or []
            if not accounts:
                return _ok({'platform': 'weibo', 'list': [], 'configured': False,
                            'updated_at': None, 'accounts': [],
                            'hint': '微博账号未配置，可在服务器 data/dynamics_config.json 添加'})
            wb_cookie = str(cfg.get('weibo_cookie') or '').strip()
            merged, account_states, latest_ts = [], [], None
            for acc in accounts:
                uid = str(acc.get('uid') or '').strip()
                if not uid:
                    continue
                name = acc.get('name') or ''
                key = f'weibo:{uid}'
                items, ts, err = _get_cached_items(
                    cache, key, WEIBO_TTL, lambda u=uid, n=name: fetch_weibo_user(u, n, wb_cookie))
                merged.extend(items)
                if ts:
                    latest_ts = max(latest_ts or 0, ts)
                account_states.append({'id': uid, 'name': name or uid, 'error': err or ''})
            merged.sort(key=lambda x: x.get('ts') or 0, reverse=True)
            return _ok({'platform': 'weibo', 'list': strip_review_items(merged[:limit]), 'configured': True,
                        'updated_at': latest_ts, 'accounts': account_states, 'hint': ''})

        if platform == 'douyin':
            targets = _get_douyin_targets(data_service)
            if not targets:
                return _ok({'platform': 'douyin', 'list': [], 'configured': False,
                            'updated_at': None, 'accounts': [],
                            'hint': '暂无可监控的抖音账号'})
            merged, account_states, latest_ts = [], [], None
            for t in targets:
                key = f'douyin:{t["live_id"]}'
                items, ts, err = _get_cached_items(
                    cache, key, DOUYIN_TTL,
                    lambda lid=t['live_id'], n=t['name'], a=t['avatar']: fetch_douyin_posts(lid, n, a, cache))
                merged.extend(items)
                if ts:
                    latest_ts = max(latest_ts or 0, ts)
                account_states.append({'id': t['live_id'], 'name': t['name'], 'error': err or ''})
            merged.sort(key=lambda x: x.get('ts') or 0, reverse=True)
            return _ok({'platform': 'douyin', 'list': strip_review_items(merged[:limit]), 'configured': True,
                        'updated_at': latest_ts, 'accounts': account_states, 'hint': ''})

        return _fail(1, 'platform 仅支持 weibo / douyin')

    return bp
