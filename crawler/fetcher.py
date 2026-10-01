#!/usr/bin/python
# coding:utf-8

# @FileName:    fetcher.py
# @Time:        2024/1/2 21:51
# @Author:      bubu
# @Project:     DouyinLiveWebFetcher

"""
抖音直播核心爬虫类
"""
import codecs
import gzip
import hashlib
import json
import os
import random
import re
import string
import subprocess
import threading
import time
import execjs
import urllib.parse
from contextlib import contextmanager
from unittest.mock import patch

import requests
import websocket
from py_mini_racer import MiniRacer

from .signature import get__ac_signature
from protobuf.douyin import *
from urllib3.util.url import parse_url
from utils.logger import get_logger
import config


# 获取JS文件路径（相对于crawler模块）
JS_DIR = os.path.join(os.path.dirname(__file__), 'js')

# room_id 文件级缓存（web_rid -> 数字房间号）：跨进程重启复用，省去 enter 解析。
# enter 接口在机房 IP 下限流严重（空响应 + 重试动辄数秒），重启/重连时直接命中缓存。
# enter 每次成功都会回写刷新，房间号变更可在下一个 enter 周期（约 30s）自愈。
_ROOM_ID_CACHE_PATH = os.path.join(os.path.dirname(JS_DIR), '..', 'data', 'room_id_cache.json')
_ROOM_ID_CACHE_TTL = 7 * 24 * 3600
_ROOM_ID_CACHE_LOCK = threading.Lock()


def _load_room_id_cache():
    try:
        with open(_ROOM_ID_CACHE_PATH, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return {}


def _cache_get_room_id(web_rid):
    with _ROOM_ID_CACHE_LOCK:
        rec = _load_room_id_cache().get(str(web_rid)) or {}
        if rec.get('room_id') and time.time() - (rec.get('ts') or 0) <= _ROOM_ID_CACHE_TTL:
            return str(rec['room_id'])
    return None


def _cache_put_room_id(web_rid, room_id):
    if not web_rid or not room_id:
        return
    try:
        with _ROOM_ID_CACHE_LOCK:
            cache = _load_room_id_cache()
            cache[str(web_rid)] = {'room_id': str(room_id), 'ts': int(time.time())}
            os.makedirs(os.path.dirname(_ROOM_ID_CACHE_PATH), exist_ok=True)
            tmp = _ROOM_ID_CACHE_PATH + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(cache, f, ensure_ascii=False)
            os.replace(tmp, _ROOM_ID_CACHE_PATH)
    except Exception:
        pass


def execute_js(js_file: str):
    """
    执行 JavaScript 文件
    :param js_file: JavaScript 文件路径
    :return: 执行结果
    """
    with open(js_file, 'r', encoding='utf-8') as file:
        js_code = file.read()

    ctx = execjs.compile(js_code)
    return ctx


# 进程级 V8 签名上下文缓存：签名脚本（a_bogus.js / sign.js）只 eval 一次，
# 后续调用直接在内存中的 V8 实例上执行。
# 背景：旧实现每次签名 execjs.compile（fork 一个 node 子进程，峰值内存几十 MB）
# 或重建 MiniRacer 实例（重复 eval 480KB 脚本）。多房间轮询重试下 node 进程
# 持续高频 spawn，1.5GB 小内存机器被换页风暴拖到整机假死（2026-09-02 19:30 事故）。
# MiniRacer 上下文非线程安全，统一用全局锁串行化（单次签名计算 <1ms，不构成瓶颈）。
_JS_CTX_LOCK = threading.Lock()
_JS_CTX_CACHE = {}


def _get_mini_ctx(script_file):
    ctx = _JS_CTX_CACHE.get(script_file)
    if ctx is None:
        with open(script_file, 'r', encoding='utf-8') as f:
            script = f.read()
        ctx = MiniRacer()
        ctx.eval(script)
        _JS_CTX_CACHE[script_file] = ctx
    return ctx


def call_mini_fn(script_file, fn, *args):
    """在缓存的 V8 上下文中调用签名函数（线程安全）。"""
    with _JS_CTX_LOCK:
        ctx = _get_mini_ctx(script_file)
        return ctx.call(fn, *args)


# 资料接口（profile/other）全局限速：所有房间共享一个限流桶。
# 实测该域在机房 IP 下有域级限流（HTTP 200 空响应）：轮询间隔 90s 时代
# 每天约 4k 次全天稳定；轮询间隔 2s 后一小时近万次即触发限流。
# 因此采用令牌跳过制（拿不到令牌本轮直接跳过，不阻塞轮询线程）：
# - 全局相邻请求至少间隔自适应的 gap（默认 2s，11 房间轮转 ~22s）
# - 空响应 => gap ×1.5 自动拉大（最高 10s）主动降速自保；
#   连续成功 => gap 缓慢回落到下限恢复检测速度
# - 连续 _PROFILE_EMPTY_LIMIT 次空响应 => 域已限流，全局暂停 _PROFILE_PAUSE 秒
# 同场次开播检测由 reflow 快检（amemv 独立桶，每 2-4s）承担，不依赖资料接口。
# 下限 1.0s 的依据：10 房间共享令牌桶（60 次/分钟，约为限流阈值 4k/日 的 2%，
# 且历史上 2s 节奏全天稳定）；任何一次空响应立即弹回 ≥1.5s，连续空响应触发全局暂停，
# 不会停留在高风险区间。
_PROFILE_API_GAP = [1.0]          # 当前自适应间隔（秒）
_PROFILE_API_GAP_FLOOR = 1.0      # 健康时的下限
_PROFILE_API_GAP_CEIL = 10.0      # 空响应退避的上限
_PROFILE_EMPTY_LIMIT = 3
_PROFILE_PAUSE = 90
_PROFILE_API_LOCK = threading.Lock()
_PROFILE_API_LAST_TS = [0.0]
_PROFILE_EMPTY_STREAK = [0]
_PROFILE_PAUSE_UNTIL = [0.0]


# ---------------------------------------------------------------------------
# 活跃 ttwid 管理（2026-09-05）
#
# 根因发现：机房 IP 上 enter 接口 0 成功不是 IP 限流，而是配置里的旧 ttwid
# 被抖音拉黑。ttwid.bytedance.com 的注册接口可实时签发全新 ttwid（免登录、
# 每次都是干净身份），新 ttwid 裸调 enter 6/6 房间成功。
# 这里维护进程级 ttwid：注册后反复使用（正常可用数小时），enter 空响应
# 即视为该 ttwid 失效，弃用并重新注册（注册冷却 60s 防刷）。
# ---------------------------------------------------------------------------
_TTWID_LOCK = threading.Lock()
_active_ttwid = ['']
_ttwid_dead_at = [0.0]     # 上次判死时间，用于注册冷却
_last_ttwid = ['']         # 最近一个被弃用/活跃的 ttwid，冷却期回退用（空值必败）


# enter 接口出口：机房 IP 对 enter 有行为级风控（直连间歇性 200 空响应，2026-09-13 实测
# 8 连发挂 3；N1 家宽出口 8/8 成功）。默认走家宽，隧道不可用时单次请求回退直连。
_ENTER_PROXIES = {'http': __import__('os').getenv('ENTER_SOCKS_PROXY', 'socks5h://172.20.0.1:7891'),
                  'https': __import__('os').getenv('ENTER_SOCKS_PROXY', 'socks5h://172.20.0.1:7891')}


def _register_ttwid():
    """向 ttwid.bytedance.com 注册一个全新 ttwid（免登录设备标识）。"""
    try:
        body = json.dumps({
            "region": "cn", "aid": 1768, "needFid": False,
            "service": "www.douyin.com",
            "migrate_info": {"ticket": "", "source": "node"},
            "cbUrlProtocol": "https", "union": True,
        }).encode()
        resp = requests.post(
            'https://ttwid.bytedance.com/ttwid/union/register/',
            data=body,
            headers={'Content-Type': 'application/json'},
            timeout=8)
        m = re.search(r'ttwid=([^;]+)', resp.headers.get('Set-Cookie', ''))
        if m:
            return m.group(1)
    except Exception:
        pass
    return ''


def _get_active_ttwid():
    """取当前活跃 ttwid；没有或刚被拉黑则重新注册（60s 冷却内回退用旧值）。"""
    with _TTWID_LOCK:
        now = time.time()
        if _active_ttwid[0]:
            return _active_ttwid[0]
        # 冷却 5s 防注册接口被刷；冷却期回退旧值而非空值——
        # 空 ttwid 的 enter 请求 100% 空响应（2026-10-01 实测定罪），
        # 旧值哪怕被拉黑也保留自愈机会，比必败请求强
        if now - _ttid_dead_at_cooldown_helper() < 5:
            return _last_ttwid[0]
        t = _register_ttwid()
        if t:
            _active_ttwid[0] = t
            _last_ttwid[0] = t
            return t
        return _last_ttwid[0]


def _ttid_dead_at_cooldown_helper():
    return _ttwid_dead_at[0]


def _invalidate_ttwid():
    """enter 空响应时调用：弃用当前 ttwid（下次 _get_active_ttwid 会重注册）。"""
    with _TTWID_LOCK:
        if _active_ttwid[0]:
            _ttwid_dead_at[0] = time.time()
            _last_ttwid[0] = _active_ttwid[0]
            _active_ttwid[0] = ''
            get_logger('liveMan', '').debug('ttwid 已失效，enter 下次调用将重新注册')


def _profile_api_acquire():
    """尝试获取一次资料接口请求令牌：间隔不足或处于限流退避期返回 False（跳过）。"""
    with _PROFILE_API_LOCK:
        now = time.time()
        if now < _PROFILE_PAUSE_UNTIL[0]:
            return False
        if now < _PROFILE_API_LAST_TS[0] + _PROFILE_API_GAP[0]:
            return False
        _PROFILE_API_LAST_TS[0] = now
        return True


def _profile_api_report(ok):
    """回报资料接口响应健康度；空响应时自适应拉大间隔，连续空响应触发全局暂停。"""
    with _PROFILE_API_LOCK:
        if ok:
            _PROFILE_EMPTY_STREAK[0] = 0
            # 平稳回落（线性 0.25s），比退避慢：限流恢复期保持谨慎
            if _PROFILE_API_GAP[0] > _PROFILE_API_GAP_FLOOR:
                _PROFILE_API_GAP[0] = max(_PROFILE_API_GAP_FLOOR,
                                           _PROFILE_API_GAP[0] - 0.25)
            return
        _PROFILE_EMPTY_STREAK[0] += 1
        # 单次空响应就先降速：限流信号越早响应，越不容易烧穿整个域。
        # 下限抬高到 1.5s：空响应说明域开始紧张，不许留在 1.0s 高速档
        _PROFILE_API_GAP[0] = min(_PROFILE_API_GAP_CEIL,
                                   max(_PROFILE_API_GAP[0] * 1.5, 1.5))
        if _PROFILE_EMPTY_STREAK[0] >= _PROFILE_EMPTY_LIMIT:
            _PROFILE_PAUSE_UNTIL[0] = time.time() + _PROFILE_PAUSE
            _PROFILE_EMPTY_STREAK[0] = 0
            log = get_logger("profile_api")
            log.warning(
                f"资料接口连续空响应，全局暂停 {_PROFILE_PAUSE}s 等待限流恢复"
            )


@contextmanager
def patched_popen_encoding(encoding='utf-8'):
    original_popen_init = subprocess.Popen.__init__

    def new_popen_init(self, *args, **kwargs):
        kwargs['encoding'] = encoding
        original_popen_init(self, *args, **kwargs)

    with patch.object(subprocess.Popen, '__init__', new_popen_init):
        yield


def generateSignature(wss, script_file=None):
    """
    生成WebSocket签名
    :param wss: WebSocket URL
    :param script_file: sign.js文件路径（默认使用crawler/js/sign.js）
    """
    if script_file is None:
        script_file = os.path.join(JS_DIR, 'sign.js')

    params = ("live_id,aid,version_code,webcast_sdk_version,"
              "room_id,sub_room_id,sub_channel_id,did_rule,"
              "user_unique_id,device_platform,device_type,ac,"
              "identity").split(',')
    wss_params = urllib.parse.urlparse(wss).query.split('&')
    wss_maps = {i.split('=')[0]: i.split("=")[-1] for i in wss_params}
    tpl_params = [f"{i}={wss_maps.get(i, '')}" for i in params]
    param = ','.join(tpl_params)
    md5 = hashlib.md5()
    md5.update(param.encode())
    md5_param = md5.hexdigest()

    # 进程级缓存上下文：不再每次读取 480KB 脚本 + 重建 V8 实例
    try:
        return call_mini_fn(script_file, "get_sign", md5_param)
    except Exception as e:
        log = get_logger("signature")
        log.error(f"签名生成失败: {e}")


def generateMsToken(length=182):
    """
    产生请求头部cookie中的msToken字段，其实为随机的107位字符
    :param length:字符位数
    :return:msToken
    """
    random_str = ''
    base_str = string.ascii_letters + string.digits + '-_'
    _len = len(base_str) - 1
    for _ in range(length):
        random_str += base_str[random.randint(0, _len)]
    return random_str


class DouyinLiveWebFetcher:
    """抖音直播数据爬虫核心类"""
    BUSINESS_MESSAGE_METHODS = {
        'WebcastChatMessage',
        'WebcastGiftMessage',
        'WebcastLikeMessage',
        'WebcastMemberMessage',
        'WebcastSocialMessage',
        'WebcastFansclubMessage',
        'WebcastEmojiChatMessage',
    }

    # enter 接口在机房 IP 下偶发限流（返回 200 空响应），带退避重试以提升稳定性
    _ENTER_API_MAX_RETRIES = 3
    _ENTER_API_RETRY_DELAY = 1

    def __init__(self, live_id, abogus_file=None, proxy_enabled=None, proxy_url=None, douyin_cookie=None):
        """
        直播间弹幕抓取对象
        :param live_id: 直播间的直播id，打开直播间web首页的链接如：https://live.douyin.com/261378947940，
                        其中的261378947940即是live_id
        :param abogus_file: a_bogus.js文件路径（默认使用crawler/js/a_bogus.js）
        :param proxy_enabled: 是否启用代理（None则从配置文件读取）
        :param proxy_url: 代理URL（None则从配置文件读取）
        :param douyin_cookie: 已登录 live.douyin.com 后取得的 Cookie（None则从配置文件读取）
        """
        # 默认JS文件路径
        if abogus_file is None:
            abogus_file = os.path.join(JS_DIR, 'a_bogus.js')

        self.abogus_file = abogus_file
        self.__ttwid = None
        self.__room_id = None
        self.last_room_title = None  # 状态轮询顺带缓存的直播主题（开播通知用）
        self._cached_anchor_name = None  # 缓存主播名字
        self._cached_anchor_id = None    # 缓存主播ID
        self.session = requests.Session()
        self.request_timeout = (5, 15)
        self.status_error_message = None
        self.ws = None
        self._ws_state_lock = threading.Lock()
        self._ws_watchdog_stop = threading.Event()
        self._ws_watchdog_thread = None
        self._ws_connect_started_at = None
        self._ws_connected_at = None
        self._ws_last_data_at = None
        self._ws_last_business_at = None
        self.live_id = live_id
        # 文件级缓存优先：命中则跳过 enter 解析（限流重灾区），重启/重连即刻就绪
        cached_rid = _cache_get_room_id(self.live_id)
        if cached_rid:
            self.__room_id = cached_rid
        self.host = "https://www.douyin.com/"
        self.live_url = "https://live.douyin.com/"
        self.user_agent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0"
        self.douyin_cookie = (douyin_cookie if douyin_cookie is not None else config.douyin_cookie_for(live_id)).strip()
        self._configured_cookies = self._parse_cookie(self.douyin_cookie)
        self.__ttwid = self._configured_cookies.get('ttwid')
        self.headers = {
            'User-Agent': self.user_agent
        }
        if self._configured_cookies:
            self.session.cookies.update(self._configured_cookies)
            self.headers['Cookie'] = self._build_cookie_header()

        # 代理配置
        self.proxy_enabled = proxy_enabled if proxy_enabled is not None else config.PROXY_ENABLED
        self.proxy_url = proxy_url if proxy_url is not None else config.get_proxy_url()
        self.proxies = config.get_proxy_config()

        if self.proxy_enabled and self.proxies:
            self.session.proxies.update(self.proxies)
            self.log = get_logger("liveMan", live_id)
            self.log.info(f"已启用代理: {self.proxy_url}")
        else:
            self.log = get_logger("liveMan", live_id)

    @staticmethod
    def _parse_cookie(cookie: str) -> dict:
        """
        将浏览器复制的 Cookie 字符串解析为字典。
        """
        cookies = {}
        if not cookie:
            return cookies
        for item in cookie.split(';'):
            if '=' not in item:
                continue
            key, value = item.split('=', 1)
            key = key.strip()
            if key:
                cookies[key] = value.strip()
        return cookies

    def _build_cookie_header(self, extra_cookies: dict = None) -> str:
        """
        合并登录 Cookie 和本次请求需要的临时 Cookie。
        """
        cookies = self._configured_cookies.copy()
        if extra_cookies:
            for key, value in extra_cookies.items():
                if value is not None and value != '':
                    cookies[key] = str(value)
        return '; '.join(f'{key}={value}' for key, value in cookies.items())

    def _headers_with_cookie(self, extra_cookies: dict = None) -> dict:
        headers = self.headers.copy()
        cookie = self._build_cookie_header(extra_cookies)
        if cookie:
            headers['Cookie'] = cookie
        return headers

    def update_douyin_cookie(self, douyin_cookie: str):
        """
        更新运行中的 Cookie 配置，供后续 HTTP 请求和下一次 WebSocket 重连使用。
        """
        self.douyin_cookie = (douyin_cookie or '').strip()
        self._configured_cookies = self._parse_cookie(self.douyin_cookie)
        self.__ttwid = self._configured_cookies.get('ttwid')
        self.session.cookies.clear()
        if self._configured_cookies:
            self.session.cookies.update(self._configured_cookies)
            self.headers['Cookie'] = self._build_cookie_header()
        else:
            self.headers.pop('Cookie', None)

    def start(self):
        self._connectWebSocket()

    def stop(self):
        self.ws.close()

    def update_log_context(self, anchor_name: str = None):
        """
        更新日志上下文，使用主播名字
        :param anchor_name: 主播名字
        """
        from utils.logger import get_logger
        room_display = f"{anchor_name}({self.live_id})" if anchor_name else f"({self.live_id})"
        self.log = get_logger("liveMan", room_display)

    def _request_failure_message(self, err):
        if isinstance(err, requests.exceptions.ProxyError):
            return "代理连接异常，等待重试..."
        if isinstance(err, requests.exceptions.Timeout):
            return "网络请求超时，等待重试..."
        if isinstance(err, requests.exceptions.ConnectionError):
            return "网络连接异常，等待重试..."
        if isinstance(err, requests.exceptions.HTTPError):
            response = getattr(err, "response", None)
            status_code = getattr(response, "status_code", None)
            if status_code in (401, 403, 429):
                return "抖音请求受限，等待重试..."
            return "抖音接口请求失败，等待重试..."
        return "直播间状态检测失败，等待重试..."

    @property
    def ttwid(self):
        """
        产生请求头部cookie中的ttwid字段，访问抖音网页版直播间首页可以获取到响应cookie中的ttwid
        :return: ttwid
        """
        if self.__ttwid:
            return self.__ttwid
        headers = {
            "User-Agent": self.user_agent,
        }
        try:
            response = self.session.get(self.live_url, headers=headers, timeout=self.request_timeout)
            response.raise_for_status()
        except Exception as err:
            print("【X】Request the live url error: ", err)
        else:
            self.__ttwid = response.cookies.get('ttwid')
            return self.__ttwid

    def _fetch_room_info_from_enter_api(self):
        """
        通过 /webcast/room/web/enter/ 接口获取直播间信息。

        2026-09-05 重大修复：机房 IP 上 enter 从部署起 0 成功（累计 7000+ 空响应），
        根因不是 IP 被限流，而是**陈旧 ttwid 被抖音拉黑**——实测同一 IP 用
        ttwid.bytedance.com 实时注册的全新 ttwid 裸调（无 a_bogus、无其他 Cookie）
        6/6 房间全部成功（200~490ms，含 status/nickname/sec_uid/avatar/场次号）。
        方案来自开源项目 blive-monitor（github.com/racheko-lab/blive-monitor）。
        现流程：优先用进程级缓存的活跃 ttwid（失败即弃）；ttwid 失效时
        自动重新注册（冷却 60s 防注册接口被刷）。

        整体截止时间：全路径单次 enter 成本封顶 ~7s（含所有重试），防止任何
        调用方被重试拖住几十秒——那是开播检测延迟的放大器。
        :return: 接口返回的 data 字典，失败返回 None
        """
        last_err = None
        deadline = time.time() + 7  # 单次调用整体预算 7s
        for attempt in range(1, self._ENTER_API_MAX_RETRIES + 1):
            try:
                # 活跃 ttwid（进程级缓存；失败过的会被清空触发重注册）
                ttwid = _get_active_ttwid()
                params = {
                    'aid': '6383', 'app_name': 'douyin_web', 'live_id': '1',
                    'device_platform': 'web', 'language': 'zh-CN',
                    'browser_language': 'zh-CN', 'browser_platform': 'Win32',
                    'browser_name': 'Chrome', 'browser_version': '130.0.0.0',
                    'web_rid': str(self.live_id),
                }
                url = 'https://live.douyin.com/webcast/room/web/enter/?' + urllib.parse.urlencode(params)
                headers = {
                    'User-Agent': self.user_agent,
                    'Accept': 'application/json',
                    'Referer': f'https://live.douyin.com/{self.live_id}',
                    'Cookie': f'ttwid={ttwid}',
                }
                # 裸请求走独立 session：主 session 挂着旧 ttwid 等历史 Cookie，
                # 混入 enter 请求反而触发风控（blive-monitor 方案=纯净 ttwid）
                try:
                    # 2026-09-17 用户指令：enter 开播检测改直连（不走 N1 家宽 socks）
                    resp = requests.get(url, headers=headers, timeout=(3, 5))
                except requests.exceptions.RequestException:
                    resp = requests.get(url, headers=headers, timeout=(3, 5))
                if not resp.text:
                    last_err = f"空响应 (status={resp.status_code})"
                    # 空响应=当前 ttwid 被拉黑：立即弃用并重注册（下一尝试生效）
                    _invalidate_ttwid()
                else:
                    data = resp.json().get('data')
                    if data and isinstance(data, dict):
                        # 自愈：enter 成功返回时刷新 room_id 缓存（主播更换房间后
                        # 旧缓存会在下一个 enter 周期被纠正，约 30s）
                        try:
                            fresh_rid = str(data.get('enter_room_id') or '')
                            if fresh_rid and fresh_rid != self.__room_id:
                                self.__room_id = fresh_rid
                                _cache_put_room_id(self.live_id, fresh_rid)
                            # 顺带收割 sec_uid：资料接口权威检测只读缓存，
                            # 依赖此处写入（避免检测路径内联 enter 被限流拖垮）
                            sec_uid = str(((data.get('user') or {}).get('sec_uid')) or '')
                            if sec_uid:
                                from services.anchor_info import _load_cache as _lc, _save_cache as _sc
                                c = _lc()
                                if (c.get('secuid:' + str(self.live_id)) or {}).get('sec_uid') != sec_uid:
                                    c['secuid:' + str(self.live_id)] = {'sec_uid': sec_uid, 'ts': int(time.time())}
                                    _sc(c)
                        except Exception:
                            pass
                        return data
                    last_err = f"数据异常 (status={resp.status_code}, len={len(resp.text)}): {resp.text[:120]}"
            except Exception as e:
                last_err = str(e)
            if attempt < self._ENTER_API_MAX_RETRIES:
                if time.time() >= deadline:
                    self.log.warning(f"enter 接口整体超时放弃（第 {attempt} 次尝试后）: {last_err}")
                    break
                self.log.warning(f"enter 接口第 {attempt} 次尝试失败（{last_err}），{self._ENTER_API_RETRY_DELAY}s 后重试")
                time.sleep(min(self._ENTER_API_RETRY_DELAY, max(0, deadline - time.time())))
            else:
                if time.time() >= deadline:
                    last_err = f"{last_err}（整体超时）"
        self.log.warning(f"enter 接口最终失败（已重试 {attempt} 次）: {last_err}")
        return None

    def _get_room_id_from_enter_api(self):
        """
        通过 enter 接口解析真实 room_id（无需登录 Cookie）。
        :return: room_id 字符串，失败返回 None
        """
        data = self._fetch_room_info_from_enter_api()
        if not data:
            return None
        room_id = data.get('enter_room_id')
        if not room_id:
            room_list = data.get('data')
            if isinstance(room_list, list) and room_list and isinstance(room_list[0], dict):
                room_id = room_list[0].get('id_str')
        return str(room_id) if room_id else None

    @property
    def room_id(self):
        """
        根据直播间的地址获取到真正的直播间roomId，有时会有错误，可以重试请求解决
        优先通过 enter 接口解析（无需登录 Cookie）；机房 IP 直连 HTML 页面常被弹验证码，
        故仅在 enter 接口失败时回退到 HTML 提取。
        :return:room_id
        """
        if self.__room_id:
            return self.__room_id
        # 优先走 enter 接口：无需 Cookie，且不触发 HTML 页面的验证码风控
        room_id = self._get_room_id_from_enter_api()
        if room_id:
            self.__room_id = room_id
            _cache_put_room_id(self.live_id, room_id)
            return self.__room_id
        # 回退：从 HTML 页面提取（住宅 IP 等无风控场景）
        url = self.live_url + self.live_id
        headers = self._headers_with_cookie({
            "ttwid": self.ttwid,
            "msToken": generateMsToken(),
            "__ac_nonce": "0123407cc00a9e438deb4",
        })
        try:
            response = self.session.get(url, headers=headers, timeout=self.request_timeout)
            response.raise_for_status()
        except Exception as err:
            self.log.error(f"Request the live room url error: {err}")
            self.status_error_message = self._request_failure_message(err)
            return None
        else:
            match = re.search(r'roomId\\":\\"(\d+)\\"', response.text)
            if match is None or len(match.groups()) < 1:
                self.log.warning("No match found for roomId, 直播间可能已结束")
                self.status_error_message = "无法获取直播间信息，等待重试..."
                return None

            self.__room_id = match.group(1)
            _cache_put_room_id(self.live_id, self.__room_id)

            return self.__room_id

    @property
    def anchor_info(self):
        """
        从抖音 API 获取主播信息
        :return: dict with anchor_name and anchor_id
        """
        # 优先返回缓存值
        if self._cached_anchor_name or self._cached_anchor_id:
            return {
                'anchor_name': self._cached_anchor_name,
                'anchor_id': self._cached_anchor_id,
                'avatar_url': getattr(self, '_cached_avatar_url', None)
            }

        # 先尝试获取 room_id
        if not self.room_id:
            self.log.warning("无法获取 room_id，使用备用方法获取主播信息")
            return self._get_anchor_info_from_html()

        data = self._fetch_room_info_from_enter_api()
        if data and data.get('user'):
            user = data.get('user')
            anchor_name = user.get('nickname')
            anchor_id = user.get('id_str')
            avatar_url = None
            try:
                thumb = user.get('avatar_thumb') or {}
                urls = thumb.get('url_list') or []
                if urls:
                    avatar_url = urls[0]
            except Exception:
                avatar_url = None
            # 缓存主播信息
            if not self._cached_anchor_name:
                self._cached_anchor_name = anchor_name
            if not self._cached_anchor_id:
                self._cached_anchor_id = anchor_id
            if avatar_url:
                self._cached_avatar_url = avatar_url
            self.log.info(f"从 API 获取主播信息: 【{anchor_name}】[{anchor_id}]")
            return {'anchor_name': anchor_name, 'anchor_id': anchor_id, 'avatar_url': avatar_url}

        self.log.warning("API 未返回用户信息，使用备用方法获取主播信息")
        return self._get_anchor_info_from_html()

    def _get_anchor_info_from_html(self):
        """
        备用方法：从直播间 HTML 中提取主播信息（使用正则表达式）
        :return: dict with anchor_name and anchor_id
        """
        url = self.live_url + self.live_id
        headers = self._headers_with_cookie({
            "ttwid": self.ttwid,
            "msToken": generateMsToken(),
            "__ac_nonce": "0123407cc00a9e438deb4",
        })
        try:
            response = self.session.get(url, headers=headers, timeout=self.request_timeout)
            response.raise_for_status()
        except Exception as err:
            self.log.error(f"从 HTML 获取主播信息失败: {err}")
            return {'anchor_name': None, 'anchor_id': None}
        else:
            # 尝试多种模式匹配主播名字
            anchor_name = None
            anchor_id = None

            # 模式1: owner.nickname
            match1 = re.search(r'"nickname":"([^"]+)"', response.text)
            if match1:
                anchor_name = match1.group(1)

            # 模式2: owner.webcast.restaurantName (有时有转义)
            match2 = re.search(r'owner\\":\\{.*?nickname\\":\\"([^\\]+)\\"', response.text)
            if match2:
                anchor_name = match2.group(1)

            # 模式3: roomInfo.owner.nickname
            match3 = re.search(r'owner.*?"nickname":"([^"]+)"', response.text)
            if match3:
                anchor_name = match3.group(1)

            # 尝试获取anchor_id
            anchor_match = re.search(r'"id":"(\d+)"', response.text)
            if anchor_match:
                anchor_id = anchor_match.group(1)

            # 解析主播头像（owner.avatar_thumb.url_list[0]）
            avatar_url = None
            try:
                avatar_match = re.search(r'avatar_thumb\":{\"url_list\":[\"([^\"]+)\"', response.text)
                if not avatar_match:
                    avatar_match = re.search(r'avatar_thumb":{"url_list":["([^"]+)"', response.text)
                if not avatar_match:
                    avatar_match = re.search(r'avatar_thumb.*?url_list.*?"(https?://[^"]+)"', response.text)
                if avatar_match:
                    avatar_url = avatar_match.group(1)
            except Exception:
                avatar_url = None

            if anchor_name:
                # 缓存主播信息
                if not self._cached_anchor_name:
                    self._cached_anchor_name = anchor_name
                if not self._cached_anchor_id:
                    self._cached_anchor_id = anchor_id
                self.log.info(f"从 HTML 获取主播信息: 【{anchor_name}】[{anchor_id}]")
            if avatar_url:
                self._cached_avatar_url = avatar_url
            return {'anchor_name': anchor_name, 'anchor_id': anchor_id, 'avatar_url': avatar_url}

    def get_ac_nonce(self):
        """
        获取 __ac_nonce
        """
        resp_cookies = self.session.get(self.host, headers=self.headers, timeout=self.request_timeout).cookies
        return resp_cookies.get("__ac_nonce")

    def get_ac_signature(self, __ac_nonce: str = None) -> str:
        """
        获取 __ac_signature
        """
        __ac_signature = get__ac_signature(self.host[8:], __ac_nonce, self.user_agent)
        self.session.cookies.set("__ac_signature", __ac_signature)
        return __ac_signature

    def get_a_bogus(self, url_params: dict):
        """
        获取 a_bogus（进程级缓存 V8 上下文，不再每次 fork node 子进程）
        """
        url = urllib.parse.urlencode(url_params)
        return call_mini_fn(self.abogus_file, "get_ab", url, self.user_agent)

    def check_live_page(self):
        """直播间页面权威检测（live.douyin.com/{web_rid}，2026-09-05 新增）。

        背景：www.douyin.com 资料接口按账号/Cookie 维度风控（bdturing 滑块），
        无 Cookie 也拿不到数据；enter 接口在机房 IP 上从未成功过。而直播间
        页面（就是人脸监控抓流用的那个页面）经验证同时给出：
        - status_str: 2=直播中（跨场次权威，页面随新场次自动更新）
        - roomId: 当前场次真实场次号（未播时是上一场的，开播即换成新号）
        - sec_uid / 主播昵称
        完全免 Cookie、免 a_bogus 签名、免 msToken，机房 IP 直连 ~800ms，
        与 www.douyin.com 是不同风控域。web_rid（房间号）永不轮换，天然
        解决「每场换场次号」的跨场次检测问题。

        返回：直播中返回新场次 room_id（并写入缓存），未开播返回 False，
        请求失败返回 None（调用方走 reflow 兜底）。
        """
        try:
            rid = str(self.live_id)
            if not rid:
                return None
            req = requests.Request(
                'GET', f'https://live.douyin.com/{rid}',
                headers={'User-Agent': self.user_agent,
                         'Accept-Language': 'zh-CN,zh;q=0.8'})
            # 裸请求：不能带 Web Cookie（带 Cookie 反而触发登录态风控）
            s = requests.Session()
            resp = s.get(f'https://live.douyin.com/{rid}',
                         headers={'User-Agent': self.user_agent,
                                  'Accept-Language': 'zh-CN,zh;q=0.8'},
                         timeout=(3, 10))
            if resp.status_code != 200 or len(resp.text) < 50000:
                return None
            html = resp.text
            m_stat = re.search(r'status_str[\\":]+(\d)', html)
            if not m_stat:
                return None
            is_live = m_stat.group(1) == '2'
            if not is_live:
                return False
            # 直播中：解析当前场次号并刷新缓存（reflow 快检钉上这个新号，
            # 同场次的秒级快检立即生效）
            m_rid = re.search(r'roomId[\\":]+(\d{15,25})', html)
            fresh_rid = m_rid.group(1) if m_rid else ''
            if fresh_rid and fresh_rid != self.__room_id:
                self.__room_id = fresh_rid
                _cache_put_room_id(self.live_id, fresh_rid)
            # 顺带收割 sec_uid（免 enter 的解析通道）
            m_sec = re.search(r'sec_uid[\\":]+([A-Za-z0-9_-]{30,80})', html)
            if m_sec:
                try:
                    from services.anchor_info import _load_cache, _save_cache
                    c = _load_cache()
                    key = 'secuid:' + str(self.live_id)
                    if not (c.get(key) or {}).get('sec_uid'):
                        c[key] = {'sec_uid': m_sec.group(1), 'ts': int(time.time())}
                        _save_cache(c)
                except Exception:
                    pass
            return fresh_rid or True
        except Exception:
            return None

    def _reflow_is_live(self):
        """移动端 reflow 接口判定开播（免 a_bogus 签名、响应快、无 web 端缓存滞后）。

        必须用免 Cookie 的裸请求：带 Web Cookie 的会话调该移动端接口会得到
        降级响应（room.status/title 均为空），快检将永远失效，开播检测只能
        等被限流的 enter 接口（实测延迟可达 1 分钟以上）。
        room.status: 2=直播中, 4=已结束/未开播。失败返回 None。"""
        try:
            rid = self.room_id
            if not rid:
                return None
            # webcast.douyin.com 在该机房网络无法解析，amemv 老域名同样可用
            url = ('https://webcast.amemv.com/webcast/room/reflow/info/'
                   f'?type_id=0&live_id=1&version_code=99.9.9&app_id=1128&room_id_str={rid}&room_id={rid}')
            resp = requests.get(url, timeout=(3, 4),
                                headers={'User-Agent': 'com.ss.android.ugc.aweme/110801'})
            if not resp.text:
                return None
            room = (resp.json().get('data') or {}).get('room') or {}
            # 顺带缓存真实直播主题（供开播通知 thing5 使用）
            _t = str(room.get('title') or '').strip()
            if _t:
                self.last_room_title = _t
            status = room.get('status')
            # 降级响应（字段缺失）= 未知而非未开播：误报 False 会被判
            # "双源确认未开播"进而拆掉在播场次
            if status is None:
                return None
            return status == 2
        except Exception:
            return None

    def check_profile_live(self):
        """用用户资料接口做开播权威检测（跨场次可靠，不受房间号轮换影响）。

        背景：抖音每场直播都会更换数字 room_id，reflow 快检钉在旧房间号上
        会永远返回"已结束"——这正是 2026-09-02 21:00 陈泽-开播晚检测 4.5 分钟
        的事故根因。资料接口 live_status/room_id 始终是主播当前状态：
        - live_status==1：正在直播，返回当前场次的 room_id（真实新号）
        - live_status!=1：未开播，返回 False
        - 请求失败/限流：返回 None（调用方继续走原有 reflow/enter 通道）

        该接口与 webcast enter 不同限流桶（aweme 域，全天实测稳定）。
        顺带刷新 room_id 文件缓存，WS 连接直接用新号。
        """
        try:
            from services.anchor_info import _get_douyin_fetcher, _douyin_ms_token, _load_cache, _save_cache
            import urllib.parse as _up

            fetcher = _get_douyin_fetcher(self.live_id)
            rec = _load_cache().get('secuid:' + str(self.live_id)) or {}
            sec_uid = rec.get('sec_uid') or ''
            if not sec_uid:
                # 无缓存：低频兜底解析（最多 5 分钟试一次，单次 enter 快速失败）。
                # 绝不允许每轮内联走 enter——限流期单次阻塞 15-25s，会把整个
                # 轮询节奏拖垮（荣一鸣 23:12 晚检测 2 分半的放大器）；
                # 正常情况下 sec_uid 由 enter 成功时顺带收割写入缓存
                now = time.time()
                if now - getattr(self, '_secuid_attempt_ts', 0) > 300:
                    self._secuid_attempt_ts = now
                    data = self._fetch_room_info_from_enter_api()
                    sec_uid = str(((data or {}).get('user') or {}).get('sec_uid') or '')
                    if sec_uid:
                        try:
                            c = _load_cache()
                            c['secuid:' + str(self.live_id)] = {'sec_uid': sec_uid, 'ts': int(now)}
                            _save_cache(c)
                        except Exception:
                            pass
                if not sec_uid:
                    return None
            params = {
                'device_platform': 'webapp', 'aid': '6383', 'channel': 'channel_pc_web',
                'sec_user_id': sec_uid, 'max_screen_width': '1920',
                'uuid': '6898563592346664002', 'version_code': '170400',
                'version_name': '17.4.0', 'cookie_enabled': 'true', 'platform': 'PC',
                'downlink': '10', 'effective_type': '4g', 'round_trip_time': '50',
            }
            a_bogus = fetcher.get_a_bogus(params)
            url = ('https://www.douyin.com/aweme/v1/web/user/profile/other/?'
                   + _up.urlencode(params) + '&a_bogus=' + str(a_bogus))
            headers = fetcher._headers_with_cookie({'msToken': _douyin_ms_token()})
            headers['Referer'] = f'https://www.douyin.com/user/{sec_uid}'
            # 出口选择：代理池可用时每个请求换一个住宅 IP（抖音按 IP 计的
            # 限流桶对每个出口都是全新的），此时令牌桶不适用（桶是给机房
            # 直连单出口用的）；池空/停用回退直连 + 原令牌桶保护
            proxy_url = None
            try:
                from services.proxy_pool import acquire as _pp_acquire, report as _pp_report
                proxy_url = _pp_acquire()
            except Exception:
                proxy_url = None
            if proxy_url is None and not _profile_api_acquire():
                return None
            # 短超时：该接口正常亚秒级返回，慢响应直接放弃交给下一轮，
            # 避免拖慢轮询节奏（开播检测延迟的放大器）
            if proxy_url:
                # 独立 session 挂代理（不污染 fetcher 主 session 的 WS/enter 直连），
                # Cookie 全量复制——a_bogus 签名与登录态是请求合法性的必要部分
                s = requests.Session()
                s.proxies.update({'http': proxy_url, 'https': proxy_url})
                s.cookies.update(fetcher.session.cookies.get_dict())
                try:
                    resp = s.get(url, headers=headers, timeout=(2, 6))
                except Exception:
                    _pp_report(proxy_url, False)
                    return None
                _pp_report(proxy_url, resp.status_code == 200 and bool(resp.text))
            else:
                resp = fetcher.session.get(url, headers=headers, timeout=(2, 3))
            if resp.status_code != 200 or not resp.text:
                if proxy_url is None:
                    _profile_api_report(ok=False)
                return None
            if proxy_url is None:
                _profile_api_report(ok=True)
            user = (resp.json() or {}).get('user') or {}
            live_status = int(user.get('live_status') or 0)
            fresh_rid = str(user.get('room_id') or user.get('room_id_str') or '')
            if live_status == 1:
                if fresh_rid and fresh_rid != self.__room_id:
                    self.__room_id = fresh_rid
                    _cache_put_room_id(self.live_id, fresh_rid)
                return fresh_rid or True
            if live_status in (0, 2, 4):
                return False
            return None
        except Exception:
            return None

    def get_room_title(self):
        """获取真实直播主题（reflow 接口 room.title，移动端 UA 免签名）。

        优先用状态轮询缓存的标题；未开播、接口限流或标题为空时返回 None，
        调用方应回退到默认文案。
        """
        if getattr(self, 'last_room_title', None):
            return self.last_room_title
        try:
            rid = self.room_id
            if not rid:
                # 重连后新建的 fetcher 实例可能尚未解析房间号：从缓存兜底，
                # 否则开播通知的直播主题会永远落到"主播开播啦"兜底文案
                try:
                    rid = _cache_get_room_id(self.live_id)
                except Exception:
                    rid = None
            if not rid:
                return None
            url = ('https://webcast.amemv.com/webcast/room/reflow/info/'
                   f'?type_id=0&live_id=1&version_code=99.9.9&app_id=1128&room_id_str={rid}&room_id={rid}')
            # 注意：必须用免 Cookie 的裸请求——带 Web Cookie 的会话调该移动端接口
            # 会得到降级响应（room.status/title 均为空）
            resp = requests.get(url, timeout=(3, 6),
                                headers={'User-Agent': 'com.ss.android.ugc.aweme/110801'})
            if not resp.text:
                return None
            room = ((resp.json() or {}).get('data') or {}).get('room') or {}
            title = str(room.get('title') or '').strip()
            if title:
                self.last_room_title = title
            return title or None
        except Exception:
            return None

    def get_room_status(self):
        """
        获取直播间开播状态:
        room_status: 2 直播已结束
        room_status: 0 直播进行中
        :return: True 表示正在直播, False 表示未开播, None 表示状态请求失败
        """
        self.status_error_message = None
        try:
            # 检查 room_id 是否可用
            if not self.room_id:
                self.log.warning("无法获取 roomId，直播间可能已结束")
                if not self.status_error_message:
                    self.status_error_message = "无法获取直播间信息，等待重试..."
                return None

            # 添加防风控排队读取延迟
            if config.ANTI_DETECTION_ENABLED and config.ANTI_DETECTION_QUEUE_READ_DELAY > 0:
                time.sleep(config.ANTI_DETECTION_QUEUE_READ_DELAY)

            data = self._fetch_room_info_from_enter_api()

            # 检查响应数据：空响应视为「查询失败」而非「未开播」，
            # 避免机房 IP 被限流期间把开播误判成未开播（开播提醒延迟的根因）
            if not data:
                # enter 被限流：用移动端 reflow 兜底判定（免签名）
                reflow = self._reflow_is_live()
                if reflow is True:
                    return True
                self.log.debug("无法获取直播间状态（API返回空响应）")
                return None

            room_status = data.get('room_status')
            user = data.get('user')
            # 捕获主播当前粉丝数（场次起止粉丝差 = 新增粉丝）
            try:
                self.last_follower_count = int((user or {}).get('follower_count') or 0) or None
            except Exception:
                self.last_follower_count = None

            # 检查 room_status
            if room_status is None:
                self.log.debug("直播间状态响应缺少 room_status 字段")
                return False

            # 顺带缓存直播主题（enter 响应 data[0].title）——开播通知 thing5 用；
            # 之前只有 reflow 兜底路径才缓存,主路径推送时刻现场请求常失败,主题总落兜底文案
            try:
                _rooms = data.get('data')
                _t = str(((_rooms[0] if isinstance(_rooms, list) and _rooms else {}) or {}).get('title') or '').strip()
                if _t:
                    self.last_room_title = _t
            except Exception:
                pass

            # 处理主播信息
            if user and isinstance(user, dict):
                user_id = user.get('id_str')
                nickname = user.get('nickname')
                # 缓存主播信息
                if nickname and not self._cached_anchor_name:
                    self._cached_anchor_name = nickname
                if user_id and not self._cached_anchor_id:
                    self._cached_anchor_id = user_id

                is_live = room_status == 0
                # enter 判未开播：reflow 复核（web room_status 有约 1-2 分钟缓存滞后）
                if not is_live:
                    reflow = self._reflow_is_live()
                    if reflow is True:
                        self.log.info("reflow 接口先于 enter 检测到开播")
                        return True
                status_text = '正在直播' if is_live else '已结束'
                self.log.debug(f"【{nickname or '未知主播'}】[{user_id or '未知ID'}]直播间：{status_text}")
                return is_live
            else:
                # 没有 user 信息，但可以根据 room_status 判断
                is_live = room_status == 0
                self.log.debug(f"直播间状态：{'正在直播' if is_live else '已结束'}")
                return is_live

        except Exception as e:
            if isinstance(e, requests.exceptions.RequestException):
                self.status_error_message = self._request_failure_message(e)
                self.log.debug(f"获取直播间状态时出错: {e}")
                return None
            if "NoneType" in str(e) and "not iterable" in str(e):
                self.status_error_message = "直播间接口返回异常，等待重试..."
                self.log.debug(f"获取直播间状态时出错: {e}")
                return None
            self.log.debug(f"获取直播间状态时出错: {e}")
            return False

    def _reset_websocket_watchdog_state(self, started_at=None):
        now = time.monotonic() if started_at is None else started_at
        with self._ws_state_lock:
            self._ws_connect_started_at = now
            self._ws_connected_at = None
            self._ws_last_data_at = None
            self._ws_last_business_at = None

    def record_websocket_open(self, now=None):
        now = time.monotonic() if now is None else now
        with self._ws_state_lock:
            self._ws_connected_at = now
            self._ws_last_data_at = None
            self._ws_last_business_at = now

    def record_websocket_data(self, now=None):
        now = time.monotonic() if now is None else now
        with self._ws_state_lock:
            self._ws_last_data_at = now

    def record_websocket_method(self, method, now=None):
        now = time.monotonic() if now is None else now
        with self._ws_state_lock:
            self._ws_last_data_at = now
            if method in self.BUSINESS_MESSAGE_METHODS:
                self._ws_last_business_at = now

    def _start_websocket_watchdog(self):
        if self._ws_watchdog_thread and self._ws_watchdog_thread.is_alive():
            return
        self._ws_watchdog_stop.clear()
        self._ws_watchdog_thread = threading.Thread(
            target=self._websocket_watchdog_loop,
            daemon=True,
            name=f"ws-watchdog-{self.live_id}"
        )
        self._ws_watchdog_thread.start()

    def _stop_websocket_watchdog(self):
        self._ws_watchdog_stop.set()

    def _websocket_watchdog_loop(self):
        while not self._ws_watchdog_stop.wait(config.WS_WATCHDOG_INTERVAL):
            if self._check_websocket_watchdog():
                break

    def _check_websocket_watchdog(self, now=None):
        now = time.monotonic() if now is None else now
        reason = self._get_websocket_watchdog_close_reason(now)
        if not reason:
            return False
        self._close_websocket_for_watchdog(reason)
        return True

    def _get_websocket_watchdog_close_reason(self, now):
        with self._ws_state_lock:
            connect_started_at = self._ws_connect_started_at
            connected_at = self._ws_connected_at
            last_data_at = self._ws_last_data_at
            last_business_at = self._ws_last_business_at

        if connect_started_at and not connected_at:
            if now - connect_started_at >= config.WS_CONNECT_TIMEOUT:
                return f"连接建立超时 {config.WS_CONNECT_TIMEOUT}s"

        if connected_at:
            data_reference = last_data_at or connected_at
            if now - data_reference >= config.WS_DATA_SILENCE_TIMEOUT:
                return f"数据静默超时 {config.WS_DATA_SILENCE_TIMEOUT}s"

            if (
                config.WS_BUSINESS_WATCHDOG_ENABLED
                and last_data_at
                and last_data_at > connected_at
            ):
                business_reference = last_business_at or connected_at
                if now - business_reference >= config.WS_BUSINESS_SILENCE_TIMEOUT:
                    return f"业务消息静默超时 {config.WS_BUSINESS_SILENCE_TIMEOUT}s"

        return None

    def _close_websocket_for_watchdog(self, reason):
        self.log.warning(f"WebSocket看门狗触发: {reason}，关闭连接以重连")
        ws = self.ws
        if not ws:
            return

        sock = getattr(ws, 'sock', None)
        if sock:
            try:
                sock.close()
            except Exception as e:
                self.log.debug(f"关闭底层 socket 失败（已忽略）: {e}")

        try:
            ws.close()
        except Exception as e:
            self.log.debug(f"关闭 WebSocket 失败（已忽略）: {e}")

    def _connectWebSocket(self):
        """
        连接抖音直播间websocket服务器，请求直播间数据
        """
        wss = ("wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/?app_name=douyin_web"
               "&version_code=180800&webcast_sdk_version=1.0.14-beta.0"
               "&update_version_code=1.0.14-beta.0&compress=gzip&device_platform=web&cookie_enabled=true"
               "&screen_width=1536&screen_height=864&browser_language=zh-CN&browser_platform=Win32"
               "&browser_name=Mozilla"
               "&browser_version=5.0%20(Windows%20NT%2010.0;%20Win64;%20x64)%20AppleWebKit/537.36%20(KHTML,"
               "%20like%20Gecko)%20Chrome/126.0.0.0%20Safari/537.36"
               "&browser_online=true&tz_name=Asia/Shanghai"
               "&cursor=d-1_u-1_fh-7392091211001140287_t-1721106114633_r-1"
               f"&internal_ext=internal_src:dim|wss_push_room_id:{self.room_id}|wss_push_did:7319483754668557238"
               f"|first_req_ms:1721106114541|fetch_time:1721106114633|seq:1|wss_info:0-1721106114633-0-0|"
               f"wrds_v:7392094459690748497"
               f"&host=https://live.douyin.com&aid=6383&live_id=1&did_rule=3&endpoint=live_pc&support_wrds=1"
               f"&user_unique_id=7319483754668557238&im_path=/webcast/im/fetch/&identity=audience"
               f"&need_persist_msg_count=15&insert_task_id=&live_reason=&room_id={self.room_id}&heartbeatDuration=0")

        signature = generateSignature(wss)
        wss += f"&signature={signature}"

        # 会话绑定设备：登录 cookie 自带的 ttwid 就是创建该会话的设备身份，
        # 不能覆盖成服务器注册的 ttwid（会话/设备不匹配 → DEVICE_BLOCKED 415）。
        # 仅匿名（无登录 cookie）时才用服务器注册的 ttwid 提供访客身份。
        _acct_cookie = self._build_cookie_header()
        if _acct_cookie:
            ws_cookie = _acct_cookie
        else:
            ws_cookie = self._build_cookie_header({"ttwid": self.ttwid})
        headers = {
            "cookie": ws_cookie,
            'user-agent': self.user_agent,
            'origin': 'https://live.douyin.com',
            'referer': 'https://live.douyin.com/',
            'accept-language': 'zh-CN,zh;q=0.9',
        }
        self.ws = websocket.WebSocketApp(wss,
                                         header=headers,
                                         on_open=self._wsOnOpen,
                                         on_message=self._wsOnMessage,
                                         on_error=self._wsOnError,
                                         on_close=self._wsOnClose)
        self._reset_websocket_watchdog_state()
        self._start_websocket_watchdog()
        try:
            # 代理配置
            if self.proxy_enabled and self.proxy_url:
                proxy_host = config.PROXY_HOST
                proxy_port = config.PROXY_PORT
                proxy_type = config.PROXY_TYPE  # http, socks4, or socks5
                self.log.info(f"WebSocket 使用代理: {proxy_type}://{proxy_host}:{proxy_port}")
                self.ws.run_forever(
                    http_proxy_host=proxy_host,
                    http_proxy_port=proxy_port,
                    proxy_type=proxy_type
                )
            elif (str(getattr(self, 'live_id', '')) in config.HOME_COOKIE_LIVE_IDS
                  and not __import__('os').path.exists(
                      __import__('os').path.join(__import__('os').path.dirname(
                          __import__('os').path.dirname(__import__('os').path.abspath(__file__))),
                          'data', 'home_ws_direct.flag'))):
                # 首页账号 WS 走 N1 家宽出口：机房 IP 直连会被掐礼物流
                # （弹幕/点赞正常、礼物归零）。急停：touch data/home_ws_direct.flag
                self.log.info('WebSocket 走 N1 家宽代理: socks5://172.20.0.1:7891')
                self.ws.run_forever(
                    http_proxy_host='172.20.0.1',
                    http_proxy_port=7891,
                    proxy_type='socks5'
                )
            else:
                self.ws.run_forever()
        except Exception:
            self.stop()
            raise
        finally:
            self._stop_websocket_watchdog()

    def _sendHeartbeat(self):
        """
        发送心跳包
        """
        while not self._ws_watchdog_stop.is_set():
            try:
                heartbeat = PushFrame(payload_type='hb').SerializeToString()
                self.ws.send(heartbeat, websocket.ABNF.OPCODE_PING)
                self.log.debug("发送心跳包")
            except Exception as e:
                self.log.error(f"心跳包检测错误: {e}")
                break
            else:
                time.sleep(config.WS_HEARTBEAT_INTERVAL)

    def _wsOnOpen(self, ws):
        """
        连接建立成功
        """
        self.record_websocket_open()
        self.log.success("WebSocket连接成功")
        threading.Thread(target=self._sendHeartbeat, daemon=True).start()

    def _wsOnMessage(self, ws, message):
        """
        接收到数据
        :param ws: websocket实例
        :param message: 数据
        """
        self.record_websocket_data()

        # 根据proto结构体解析对象
        package = PushFrame().parse(message)
        response = Response().parse(gzip.decompress(package.payload))

        # 返回直播间服务器链接存活确认消息，便于持续获取数据
        if response.need_ack:
            ack = PushFrame(log_id=package.log_id,
                            payload_type='ack',
                            payload=response.internal_ext.encode('utf-8')
                            ).SerializeToString()
            ws.send(ack, websocket.ABNF.OPCODE_BINARY)

        # 根据消息类别解析消息体
        if response.messages_list:
            for msg in response.messages_list:
                method = msg.method
                self.record_websocket_method(method)
                try:
                    {
                        'WebcastChatMessage': self._parseChatMsg,  # 聊天消息
                        'WebcastGiftMessage': self._parseGiftMsg,  # 礼物消息
                        'WebcastLikeMessage': self._parseLikeMsg,  # 点赞消息
                        'WebcastMemberMessage': self._parseMemberMsg,  # 进入直播间消息
                        'WebcastSocialMessage': self._parseSocialMsg,  # 关注消息
                        'WebcastRoomUserSeqMessage': self._parseRoomUserSeqMsg,  # 直播间统计
                        'WebcastFansclubMessage': self._parseFansclubMsg,  # 粉丝团消息
                        'WebcastControlMessage': self._parseControlMsg,  # 直播间状态消息
                        'WebcastEmojiChatMessage': self._parseEmojiChatMsg,  # 聊天表情包消息
                        'WebcastRoomStatsMessage': self._parseRoomStatsMsg,  # 直播间统计信息
                        'WebcastRoomMessage': self._parseRoomMsg,  # 直播间信息
                        'WebcastRoomRankMessage': self._parseRankMsg,  # 直播间排行榜信息
                        'WebcastRoomStreamAdaptationMessage': self._parseRoomStreamAdaptationMsg,  # 直播间流配置
                    }.get(method)(msg.payload)
                except Exception:
                    pass

    def _wsOnError(self, ws, error):
        self.log.error(f"WebSocket错误: {error}")

    def _wsOnClose(self, ws, *args):
        self.get_room_status()
        self.log.warning("WebSocket连接已关闭")

    def _parseChatMsg(self, payload):
        """聊天消息"""
        message = ChatMessage().parse(payload)
        user_name = message.user.nick_name
        user_id = message.user.id
        content = message.content
        self.log.debug(f"【聊天】[{user_id}]{user_name}: {content}")

    def _parseGiftMsg(self, payload):
        """礼物消息"""
        message = GiftMessage().parse(payload)
        user_name = message.user.nick_name
        gift_name = message.gift.name
        gift_cnt = message.combo_count
        self.log.debug(f"【礼物】{user_name} 送出了 {gift_name}x{gift_cnt}")

    def _parseLikeMsg(self, payload):
        '''点赞消息'''
        message = LikeMessage().parse(payload)
        user_name = message.user.nick_name
        count = message.count
        self.log.debug(f"【点赞】{user_name} 点了{count}个赞")

    def _parseMemberMsg(self, payload):
        '''进入直播间消息'''
        message = MemberMessage().parse(payload)
        user_name = message.user.nick_name
        user_id = message.user.id
        gender = ["女", "男"][message.user.gender]
        self.log.debug(f"【进场】[{user_id}][{gender}]{user_name} 进入了直播间")

    def _parseSocialMsg(self, payload):
        '''关注消息'''
        message = SocialMessage().parse(payload)
        user_name = message.user.nick_name
        user_id = message.user.id
        self.log.debug(f"【关注】[{user_id}]{user_name} 关注了主播")

    def _parseRoomUserSeqMsg(self, payload):
        '''直播间统计'''
        message = RoomUserSeqMessage().parse(payload)
        current = message.total
        total = message.total_pv_for_anchor
        self.log.debug(f"【统计】当前观看人数: {current}, 累计观看人数: {total}")

    def _parseFansclubMsg(self, payload):
        '''粉丝团消息'''
        message = FansclubMessage().parse(payload)
        content = message.content
        self.log.debug(f"【粉丝团】{content}")

    def _parseEmojiChatMsg(self, payload):
        '''聊天表情包消息'''
        message = EmojiChatMessage().parse(payload)
        emoji_id = message.emoji_id
        user = message.user
        common = message.common
        default_content = message.default_content
        self.log.debug(f"【表情包】emoji_id={emoji_id}, default_content={default_content}")

    def _parseRoomMsg(self, payload):
        message = RoomMessage().parse(payload)
        common = message.common
        room_id = common.room_id
        self.log.debug(f"【直播间】直播间id:{room_id}")

    def _parseRoomStatsMsg(self, payload):
        message = RoomStatsMessage().parse(payload)
        display_long = message.display_long
        self.log.debug(f"【直播统计】{display_long}")

    def _parseRankMsg(self, payload):
        message = RoomRankMessage().parse(payload)
        ranks_list = message.ranks_list
        self.log.debug(f"【排行榜】{ranks_list}")

    def _parseControlMsg(self, payload):
        '''直播间状态消息'''
        message = ControlMessage().parse(payload)

        if message.status == 3:
            self.log.warning("直播间已结束")
            self.stop()

    def _parseRoomStreamAdaptationMsg(self, payload):
        message = RoomStreamAdaptationMessage().parse(payload)
        adaptationType = message.adaptation_type
        self.log.debug(f'直播间adaptation: {adaptationType}')
