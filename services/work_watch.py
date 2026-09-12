# -*- coding: utf-8 -*-
"""作品更新检测轮询：定时拉取首页主播的抖音最新作品，发现新作品时触发订阅消息推送。

状态文件: data/work_watch.json —— 记录每个主播已见过的最新作品（id + 时间戳）。
首次运行仅记录基线不推送，避免把历史作品当成新作品轰炸用户；
之后每个周期只推送比上次快照更新的作品（单主播单周期最多 3 条）。
"""

import json
import os
import threading
import time

from utils.logger import get_logger

logger = get_logger('work_watch')

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATE_PATH = os.path.join(BASE_DIR, 'data', 'work_watch.json')

CHECK_INTERVAL = int(os.environ.get('WORK_WATCH_CHECK_INTERVAL', '300'))  # 轮询间隔(秒)
MAX_NOTIFY_PER_CYCLE = 3        # 单周期单个主播最多推送条数
RECENT_WINDOW = 24 * 3600       # 只推送 24 小时内发布的新作品

_LOCK = threading.Lock()


def _load_state():
    try:
        with open(STATE_PATH, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return {}


def _save_state(state):
    try:
        os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
        tmp = STATE_PATH + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(state, f, ensure_ascii=False)
        os.replace(tmp, STATE_PATH)
    except Exception as e:
        logger.warning(f'写入作品状态失败: {e}')


_CHECK_LOCK = threading.Lock()


def check_once(data_service=None):
    """执行一轮新作品检测。返回触发推送的条数。（串行化：防止手动触发与轮询并发重复推送）"""
    with _CHECK_LOCK:
        return _check_once_inner(data_service)


def _check_once_inner(data_service=None):
    """执行一轮新作品检测的实际逻辑。"""
    from datetime import datetime

    from api.dynamics import _get_douyin_targets, fetch_douyin_posts, _load_cache
    from api.mini_program import notify_event

    state = _load_state()
    notified = 0
    for t in _get_douyin_targets(data_service):
        live_id = t['live_id']
        try:
            items, _err = fetch_douyin_posts(live_id, t['name'], t['avatar'], _load_cache())
        except Exception as e:
            logger.warning(f'[{live_id}] 拉取作品失败: {e}')
            continue
        if not items:
            continue

        rec = state.get(live_id) or {}
        last_ts = rec.get('last_ts') or 0
        last_id = rec.get('last_post_id') or ''

        # 新作品：id 更新且发布时间晚于上次快照，且在近 24h 内
        new_posts = [x for x in items
                     if x.get('id') and x['id'] != last_id
                     and (x.get('ts') or 0) > last_ts
                     and (time.time() - (x.get('ts') or 0)) <= RECENT_WINDOW]
        new_posts.sort(key=lambda x: x.get('ts') or 0)  # 旧 -> 新
        for x in new_posts[:MAX_NOTIFY_PER_CYCLE]:
            detail = ' '.join(str(x.get('text') or '').split()).strip() or '发布了新作品'
            try:
                sent = notify_event(
                    'work',
                    streamer_name=x.get('author') or t['name'],
                    streamer_id=live_id,
                    detail=detail,
                    page='pages/dynamic/dynamic',
                    # 推送时间口径=作品真实发布时刻（运行日志/微信通知均显示它）
                    event_time=datetime.fromtimestamp(x.get('ts') or 0),
                    throttle_seconds=60,
                    work_meta={'cover': (x.get('images') or [''])[0] or '',
                               'publish_time': x.get('time') or '',
                               'avatar': (x.get('avatar') or t.get('avatar') or '').strip()},
                )
            except Exception as e:
                logger.warning(f'[{live_id}] 作品通知发送异常: {e}')
                sent = 0
            if sent:
                notified += sent
                logger.info(f'[{live_id}] 已推送新作品通知: {detail}')

        # 无论是否推送成功都推进快照：作品已被"看见"，避免后续重复打扰
        newest = max(items, key=lambda x: x.get('ts') or 0)
        if (newest.get('ts') or 0) > last_ts or not last_id:
            state[live_id] = {
                'last_post_id': newest.get('id'),
                'last_ts': newest.get('ts') or 0,
                'updated_at': int(time.time()),
            }

    with _LOCK:
        _save_state(state)
    return notified


def start_work_watch_poller(data_service=None, interval=None):
    """启动作品更新检测轮询线程（幂等）。"""
    if getattr(start_work_watch_poller, '_started', False):
        return
    start_work_watch_poller._started = True
    interval_s = interval or CHECK_INTERVAL

    def worker():
        time.sleep(60)  # 启动缓冲：让监控主体先就绪
        while True:
            try:
                n = check_once(data_service)
                if n:
                    logger.info(f'作品更新检测完成: 本轮推送 {n} 条')
            except Exception as e:
                logger.error(f'作品更新检测出错: {e}')
            time.sleep(interval_s)

    threading.Thread(target=worker, daemon=True, name='work-watch-poller').start()
    logger.info(f'作品更新检测轮询已启动: 间隔 {interval_s}s')
