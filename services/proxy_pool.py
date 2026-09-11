"""短效代理 IP 供给（易代理 API 提取式）——单 IP 服役模型。

为资料接口（profile API）提供出口：同一时刻只有一个现役 IP，
持续使用直到「过期 / 被抖音限流 / 连续失败」才换下一个。
enter / WS 弹幕连接不经过本模块（延迟敏感，保持直连）。

为什么单 IP 服役而不是池轮换：
- 同批提取的 IP 过期时间参差，批量池要么浪费（同刻到期整批报废，
  实测曾达 5.5 万 IP/天），要么轮换逻辑复杂
- 一次取 1 个、用到 expire_time 为止，消耗 = 1 IP / (1-3 分钟)
  ≈ 500-1500 IP/天，成本可控且零浪费
- 限流信号（资料接口空响应）连续 2 次立即换 IP——住宅 IP 换新
  即满血；换新有 15s 冷却，防平台故障时刷爆提取配额

余额保护：API 返回剩余 number，低于阈值告警，归零自动停用并
回退直连（监控不因代理商欠费而中断，由原令牌桶兜底）。
"""
import threading
import time
from datetime import datetime

import requests

from utils.logger import get_logger

logger = get_logger("proxy_pool")

import os
import threading
import time
from datetime import datetime

import requests

from utils.logger import get_logger

logger = get_logger("proxy_pool")

# 易代理 API 提取链接（极速B池，JSON 格式带各自独立过期时间）
PROXY_API_URL = "http://api3.ydaili.cn/tools/BMeasureApi.ashx?action=BEAPI&secret=4D30DD0EA9F82FB6E550CE3B4DD7FF1A8D3995B6C3FAE1D8BA42A3A78DC3EA8C28BFFAE36C09FAA1&number=1&orderId=SH20220410201427726&format=json&type=1&jsonMeta=1111"

# 总开关：容器内 /app/data/proxy_enabled 存在才启用代理（卷映射到宿主机
# /root/DouyinLiveHub/data/）。默认不存在 = 停用。风控冷却期直接删文件。
_ENABLE_FILE = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), 'data', 'proxy_enabled')

_REFETCH_COOLDOWN = 15         # 两次提取之间的最小间隔（秒）：限流换新不受阻，
                              # 但平台故障/连续死 IP 时把消耗封顶在 4 IP/分钟
_FAIL_LIMIT = 2                # 现役 IP 连续失败次数上限，达到即退役
_BALANCE_WARN = 1000          # 剩余 IP 余额告警阈值

_lock = threading.Lock()
_current = None       # {'url', 'expire', 'fails'}  现役 IP
_last_fetch_ts = 0.0
_balance = None       # 剩余可提取 IP 数（None=未知）
_disabled = [False]   # 余额耗尽/平台故障时置 True，全部回退直连
_stats = {'hits': 0, 'ok': 0, 'err': 0, 'fetch': 0, 'retire': 0}


def _parse_expire(s):
    """'2026-09-04 23:40:21' -> epoch 秒；解析失败按 60 秒保守处理。"""
    try:
        return datetime.strptime(s, '%Y-%m-%d %H:%M:%S').timestamp() - time.timezone
    except Exception:
        return time.time() + 60


def _retire_current_locked(reason):
    """退役现役 IP（调用方必须持有 _lock）。"""
    global _current
    if _current is not None:
        _stats['retire'] += 1
        logger.info(f"代理退役: {_current['url']}（{reason}）")
        _current = None


def _fetch_new_locked():
    """提取一个新 IP 顶上现役位（调用方必须持有 _lock）。"""
    global _last_fetch_ts, _balance, _current
    now = time.time()
    if now - _last_fetch_ts < _REFETCH_COOLDOWN:
        return
    _last_fetch_ts = now
    try:
        r = requests.get(PROXY_API_URL, timeout=8)
        data = r.json()
        if str(data.get('status')) != 'success':
            logger.warning(f"代理提取 API 异常: {data.get('status')}")
            return
        _balance = data.get('number')
        items = data.get('data') or []
        if not items:
            logger.warning("代理提取返回空列表")
            return
        it = items[0]
        _current = {
            'url': f"http://{it['ip']}:{it['port']}",
            'expire': _parse_expire(it.get('expire_time', '')),
            'fails': 0,
        }
        _stats['fetch'] += 1
        logger.info(f"新代理服役: {_current['url']}"
                     f"（到期 {it.get('expire_time')}，余额 {_balance}）")
        if isinstance(_balance, int):
            if _balance <= 0:
                logger.warning("代理余额耗尽，资料接口回退直连模式")
                _disabled[0] = True
                _current = None
            elif _balance <= _BALANCE_WARN:
                logger.warning(f"代理余额仅剩 {_balance} 个 IP，请及时充值易代理")
    except Exception as e:
        logger.warning(f"代理提取失败（资料接口临时直连）: {e}")


def acquire():
    """取现役代理 URL；无可用代理返回 None（调用方直连）。

    开关：宿主机 `touch data/proxy_enabled` 启用，删除该文件停用。
    2026-09-05 事故教训：同一 Cookie 身份短时间从数百个 IP 出现会触发
    抖音账号级风控（bdturing 滑块挑战，直连也被打 0B）。停用开关
    即为风控冷却手段——停用后资料接口回退直连+自适应令牌桶，请求量
    自动收敛到接近零，身份风控自然衰减。

    现役 IP 健康（未到期、未达失败上限）就持续复用；
    到期 / 限流退役后立即提取新 IP 顶上（受提取冷却保护）。
    """
    if _disabled[0] or not os.path.exists(_ENABLE_FILE):
        return None
    with _lock:
        now = time.time()
        if _current is not None:
            if _current['expire'] <= now + 3:
                _retire_current_locked('到期')
            elif _current['fails'] >= _FAIL_LIMIT:
                _retire_current_locked('连续失败/疑似限流')
        if _current is None:
            _fetch_new_locked()
        if _current is None:
            return None
        _stats['hits'] += 1
        return _current['url']


def report(proxy_url, ok):
    """回报一次现役 IP 的请求结果：ok=False 记一次失败。

    连续 _FAIL_LIMIT 次失败（资料接口空响应=该 IP 已被抖音限流）
    由下一次 acquire 时退役换新。
    """
    with _lock:
        if _current is not None and _current['url'] == proxy_url:
            if ok:
                _current['fails'] = 0
                _stats['ok'] += 1
            else:
                _current['fails'] += 1
                _stats['err'] += 1


def is_active():
    """代理供给是否可用（供上层决定是否解除直连限流）。"""
    return not _disabled[0]


def snapshot():
    """状态快照（面板/日志用）。"""
    with _lock:
        return {
            'active': not _disabled[0],
            'current': _current['url'] if _current else None,
            'expire_in': max(0, int(_current['expire'] - time.time())) if _current else 0,
            'balance': _balance,
            'stats': dict(_stats),
        }
