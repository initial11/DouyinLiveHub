# -*- coding: utf-8 -*-
"""主播资料工具（2026-09-25 自 api/dynamics.py 拆出；动态页作品/微博功能已删除，本模块仅保留监控链路依赖的主播信息获取）。

- _fetch_anchor_profile: 昵称/头像/粉丝数（资料接口 a_bogus 签名，限流时 reflow 兜底）
- get_anchor_follower_count / get_anchor_avatar: 场次起止粉丝数与头像
- get_anchor_fansclub_total: 粉丝团总人数
- sec_uid 解析结果缓存: data/dynamics_cache.json（30 天）
"""
import json
import os
import threading
import time
import urllib.parse

import requests

import config
from utils.logger import get_logger

logger = get_logger("anchor_info")

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, 'data')
CACHE_PATH = os.path.join(DATA_DIR, 'dynamics_cache.json')

SEC_UID_TTL = 30 * 24 * 3600   # sec_uid 解析结果缓存 30 天

_douyin_fetchers = {}
_douyin_fetcher_lock = threading.Lock()


def _now():
    return time.time()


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
        logger.warning(f"写入主播资料缓存失败: {e}")


def _get_douyin_fetcher(live_id):
    """按房间号复用 DouyinLiveWebFetcher 的会话 / Cookie / a_bogus 签名能力（不启动监控线程）。

    enter/资料接口都会用实例的 live_id 拼 web_rid，必须按房间各建一个实例；
    Cookie 在管理面板更新后（config.DOUYIN_COOKIE 变化）需重建实例以生效。
    """
    with _douyin_fetcher_lock:
        f = _douyin_fetchers.get(live_id)
        # 固定用主 Cookie：不随房间路由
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
