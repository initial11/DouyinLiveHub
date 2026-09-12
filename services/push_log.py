"""小程序订阅消息推送日志（MySQL mp_push_logs 表，线程安全，环形上限）。

2026-09-11 由 data/push_logs.json 迁移入库，原文件保留为迁移前备份；
接口语义（环形裁剪/按条件过滤/按 ts 删除）与 JSON 时代一致。
"""
import json
import os
import threading
import time

from services import mp_mysql_store

# 原 JSON 路径常量保留（不再读写），供运维核对迁移前备份位置
PUSH_LOG_PATH = os.environ.get(
    'PUSH_LOG_PATH',
    os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'data', 'push_logs.json'),
)
PUSH_LOG_MAX = int(os.environ.get('PUSH_LOG_MAX', '2000'))

_LOCK = threading.Lock()


def _load():
    return mp_mysql_store.push_logs_all()


def _save(logs):
    mp_mysql_store.push_logs_save(logs)


def append_push_log(openid, etype, template_id, page, success, errcode=None, errmsg=None, streamer='', source='event', detail='', work_meta=None, ts=None):
    """记录一次订阅消息发送。source: event=事件触发 / test=手动测试。ts 可指定事件真实时刻（如作品发布时刻）。

    detail: 事件摘要（作品=文案、弹幕=内容等），小程序运行日志页展示用。
    work_meta: 作品事件附加信息 dict（cover/publish_time），有值才写入。"""
    entry = {
        'ts': int(ts) if ts else int(time.time()),
        'openid': openid,
        'etype': etype,
        'source': source,
        'template_id': template_id,
        'page': page,
        'streamer': streamer or '',
        'detail': detail or '',
        'success': bool(success),
        'errcode': errcode,
        'errmsg': errmsg,
    }
    if work_meta:
        entry['work_cover'] = work_meta.get('cover') or ''
        entry['work_publish_time'] = work_meta.get('publish_time') or ''
        entry['work_avatar'] = work_meta.get('avatar') or ''
    with _LOCK:
        logs = _load()
        logs.append(entry)
        if len(logs) > PUSH_LOG_MAX:
            logs = logs[-PUSH_LOG_MAX:]
        _save(logs)
    return entry


def list_push_logs(limit=100, openid=None, etype=None, success=None):
    """按条件查询推送日志，新在前。"""
    with _LOCK:
        logs = list(_load())
    logs.reverse()
    if openid:
        logs = [x for x in logs if x.get('openid') == openid]
    if etype:
        logs = [x for x in logs if x.get('etype') == etype]
    if success is not None:
        logs = [x for x in logs if bool(x.get('success')) == bool(success)]
    return logs[:max(1, min(int(limit or 100), 1000))]


def clear_push_logs(etype=None):
    """清空推送日志；etype 非空时仅删除该类型。返回删除条数。"""
    with _LOCK:
        logs = _load()
        if etype:
            kept = [x for x in logs if x.get('etype') != etype]
            removed = len(logs) - len(kept)
            if removed:
                _save(kept)
            return removed
        removed = len(logs)
        if removed:
            _save([])
        return removed


def remove_push_log(ts):
    """按 ts 删除单条推送日志。返回 1 删除 / 0 未找到。"""
    with _LOCK:
        logs = _load()
        kept = [x for x in logs if x.get('ts') != ts]
        if len(kept) != len(logs):
            _save(kept)
            return 1
        return 0


def push_log_stats():
    """汇总：总数 / 成功数 / 失败数 / 最近一条时间。"""
    with _LOCK:
        logs = _load()
    total = len(logs)
    ok_count = sum(1 for x in logs if x.get('success'))
    last_ts = logs[-1]['ts'] if logs else 0
    return {'total': total, 'success': ok_count, 'fail': total - ok_count, 'last_ts': last_ts}
