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


def append_push_log(openid, etype, template_id, page, success, errcode=None, errmsg=None, streamer='', source='event', detail='', ts=None, title=''):
    """记录一次订阅消息发送。source: event=事件触发 / test=手动测试。ts 可指定事件真实时刻（如开播命中时刻）。

    detail: 事件摘要（人脸=命中说明、弹幕=内容等），小程序运行日志页展示用。"""
    entry = {
        'ts': int(ts) if ts else int(time.time()),
        'openid': openid,
        'etype': etype,
        'source': source,
        'template_id': template_id,
        'page': page,
        'streamer': streamer or '',
        'title': title or '',
        'detail': detail or '',
        'success': bool(success),
        'errcode': errcode,
        'errmsg': errmsg,
    }
    mp_mysql_store.push_log_append(entry, PUSH_LOG_MAX)
    return entry


def list_push_logs(limit=100, openid=None, etype=None, success=None):
    """按条件查询推送日志,新在前(单查询,不再全表重写)。"""
    return mp_mysql_store.push_logs_list(
        limit=max(1, min(int(limit or 100), 1000)),
        openid=openid or None, etype=etype or None, success=success)


def clear_push_logs(etype=None):
    """清空推送日志;etype 非空时仅删除该类型。返回删除条数。"""
    return mp_mysql_store.push_logs_clear(etype=etype or None)


def remove_push_log(ts):
    """按 ts 删除单条推送日志。返回 1 删除 / 0 未找到。"""
    return mp_mysql_store.push_logs_remove_ts(ts)


def push_log_stats():
    """汇总:总数 / 成功数 / 失败数 / 最近一条时间(单查询)。"""
    return mp_mysql_store.push_logs_stats()
