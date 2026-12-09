"""
轻量进程内 TTL 缓存。

用途：小程序 200 人并发时，绝大多数用户请求的是同一份共享数据
（主播列表 / 历史回放列表），没必要每个请求都打一遍 MySQL。
给热点接口加 5~15 秒 TTL 缓存，可以把 DB 压力降一个数量级。

线程安全：读写各自持锁；值可以是任意对象，调用方必须只读使用
（不要在拿到缓存对象后原地修改它，否则会污染其他请求看到的数据）。
"""
import threading
import time


class TTLCache:
    """简单 dict 型 TTL 缓存。容量上限防止 key 无限增长。"""

    def __init__(self, maxsize: int = 512):
        self._data = {}  # key -> (expire_ts, value)
        self._lock = threading.Lock()
        self._maxsize = maxsize

    def get(self, key):
        """命中且未过期则返回值，否则返回 None。"""
        now = time.monotonic()
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            expire_ts, value = item
            if now >= expire_ts:
                # 惰性删除：读到过期条目时顺手清掉
                self._data.pop(key, None)
                return None
            return value

    def set(self, key, value, ttl: float):
        """写入缓存，ttl 秒后过期。"""
        now = time.monotonic()
        with self._lock:
            if len(self._data) >= self._maxsize:
                # 容量满了先清一轮过期的，还满就整体清空（热点接口 key 少，几乎不会走到）
                self._data = {k: v for k, v in self._data.items() if v[0] > now}
                if len(self._data) >= self._maxsize:
                    self._data.clear()
            self._data[key] = (now + ttl, value)

    def get_or_set(self, key, ttl: float, factory):
        """取缓存；未命中则调用 factory() 生成并写入。factory 必须返回只读安全对象。"""
        value = self.get(key)
        if value is not None:
            return value
        value = factory()
        self.set(key, value, ttl)
        return value
