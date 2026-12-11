# -*- coding: utf-8 -*-
"""跨容器监控存活心跳（2026-12-10 进程分离配套）。

分离部署后房间监控线程在 ingest 容器，面板(api 容器)无法用
thread.is_alive() 判断——改用 Redis 心跳：ingest 的监控循环/WS 消息
入口定期 SETEX mon_alive:{live_id}（90 秒 TTL），api 查 key 是否存在。
"""
import os
import time

import config

_REDIS = None
_LAST_TOUCH = {}
_TOUCH_INTERVAL = 30.0   # 心跳节流：同房间 30 秒最多写一次
_ALIVE_TTL = 300         # 心跳过期时间（秒）——轮询间隔可能超 90s 导致 key 闪烁（面板按钮跳变），放宽到 300s


def _client():
    global _REDIS
    if _REDIS is None:
        import redis
        url = os.environ.get('SOCKETIO_MESSAGE_QUEUE', 'redis://redis:6379/0')
        _REDIS = redis.Redis.from_url(url, decode_responses=True)
    return _REDIS


def touch_room_alive(live_id):
    """采集侧心跳：监控循环/WS 消息入口调用（内部节流，失败静默不影响采集）。"""
    try:
        now = time.time()
        if now - _LAST_TOUCH.get(live_id, 0) < _TOUCH_INTERVAL:
            return
        _LAST_TOUCH[live_id] = now
        _client().setex(f'mon_alive:{live_id}', _ALIVE_TTL, '1')
    except Exception:
        pass


def is_room_alive(live_id):
    """api 侧判定：心跳 key 存在 = 监控线程活着。Redis 不可用时返回 False。"""
    try:
        return bool(_client().get(f'mon_alive:{live_id}'))
    except Exception:
        return False
