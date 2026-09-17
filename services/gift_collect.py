# -*- coding: utf-8 -*-
"""礼物采集总开关（2026-09-13）。

存 mp_kv 的 feature_flags 块下 gift_collect 键，缺省开启。
关闭时：除首页账号（config.HOME_COOKIE_LIVE_IDS）外的所有直播间不再采集礼物——
不入库 gift_messages、不更新贡献、行为监控不计礼物、不发礼物推送；
小程序场次页贡献榜空态改显示「后端采集账号异常」。首页账号始终采集。
"""
import time
import threading

from services import mp_mysql_store

_LOCK = threading.Lock()
_TTL = 5  # 秒：开关读取加短缓存，礼物风暴时避免每条消息都查库
_cache = [True, 0.0]  # [值, 读取时间]


def enabled():
    now = time.time()
    if _cache[1] and now - _cache[1] < _TTL:
        return _cache[0]
    with _LOCK:
        val = bool(mp_mysql_store.flags_all().get('gift_collect', True))
    _cache[0], _cache[1] = val, now
    return val


def set_enabled(v):
    with _LOCK:
        flags = mp_mysql_store.flags_all()
        flags['gift_collect'] = bool(v)
        mp_mysql_store.flags_save(flags)
    _cache[0], _cache[1] = bool(v), time.time()
    return bool(v)


_home_cache = [True, 0.0]  # 首页三账号独立开关（gift_collect_home）


def home_enabled():
    now = time.time()
    if _home_cache[1] and now - _home_cache[1] < _TTL:
        return _home_cache[0]
    with _LOCK:
        val = bool(mp_mysql_store.flags_all().get('gift_collect_home', True))
    _home_cache[0], _home_cache[1] = val, now
    return val


def set_home_enabled(v):
    with _LOCK:
        flags = mp_mysql_store.flags_all()
        flags['gift_collect_home'] = bool(v)
        mp_mysql_store.flags_save(flags)
    _home_cache[0], _home_cache[1] = bool(v), time.time()
    return bool(v)
