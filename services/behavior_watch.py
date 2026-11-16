"""行为监控配置与触发。

后台在 mp-users「行为监控」里配置：
- 被监控用户：关注对象（按昵称或抖音用户 ID 匹配）
- 被监控直播间：已添加的监控房间（可勾选 hidden 隐藏，仅管理面板可见）
- 监控行为：chat 弹幕 / mic 连麦 / gift 礼物

当「被监控用户」在「被监控直播间」内发生监控行为时，向开启了对应
提醒类型的订阅用户推送通知（绕过首页主播/订阅主播过滤，保留总闸、
额度、免打扰和用户类型开关）。
"""
import json
import os
import threading
import time
from datetime import datetime

from services import mp_mysql_store
from utils.logger import get_logger

logger = get_logger("behavior_watch")

# 原 data/behavior_watch.json 路径常量保留（不再读写），供运维核对迁移前备份位置
_CONFIG_PATH = os.environ.get(
    'BEHAVIOR_WATCH_PATH',
    os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data', 'behavior_watch.json')),
)
_LOCK = threading.RLock()

EVENT_NAMES = {'chat': '弹幕', 'mic': '连麦', 'gift': '礼物'}

_DEFAULT = {'users': [], 'rooms': [], 'events': ['chat', 'gift', 'mic']}


def get_config():
    with _LOCK:
        # 2026-09-11 起配置存 MySQL mp_kv 表（原 behavior_watch.json 保留为迁移前备份）
        data = mp_mysql_store.behavior_config_all()
        if isinstance(data, dict):
            return {
                'users': data.get('users') or [],
                'rooms': data.get('rooms') or [],
                'events': data.get('events') or list(_DEFAULT['events']),
            }
        return {k: list(v) if isinstance(v, list) else v for k, v in _DEFAULT.items()}


def save_config(users=None, rooms=None, events=None):
    with _LOCK:
        cur = get_config()
        cfg = {
            'users': cur['users'] if users is None else users,
            'rooms': cur['rooms'] if rooms is None else [str(x) for x in rooms],
            'events': cur['events'] if events is None else [e for e in events if e in EVENT_NAMES],
        }
        mp_mysql_store.behavior_config_save(cfg)
    return cfg


def add_user(uid, name, custom_name=''):
    """添加被监控用户。name=匹配昵称（弹幕发送者昵称），custom_name=推送显示昵称（可自定义）。"""
    uid = str(uid or '').strip()
    name = str(name or '').strip()
    custom_name = str(custom_name or '').strip()
    if not uid and not name:
        return False
    with _LOCK:
        cfg = get_config()
        if not any(u.get('id') == uid for u in cfg['users']):
            cfg['users'].append({
                'id': uid,
                'name': name or uid,
                'custom_name': custom_name,
            })
            save_config(users=cfg['users'])
    return True


def rename_user(uid, custom_name):
    """设置/清空用户的自定义显示昵称。"""
    with _LOCK:
        cfg = get_config()
        for u in cfg['users']:
            if str(u.get('id')) == str(uid):
                u['custom_name'] = str(custom_name or '').strip()
                save_config(users=cfg['users'])
                return True
    return False


def remove_user(uid):
    with _LOCK:
        cfg = get_config()
        users = [u for u in cfg['users'] if str(u.get('id')) != str(uid)]
        if len(users) != len(cfg['users']):
            save_config(users=users)
            return True
    return False


# ---- 首页直播连麦闸(2026-10-19):任一首页账号开播时停检连麦 ----
_HOME_LIVE_GATE = {'v': False, 'ts': 0.0}
_HOME_LIVE_GATE_LOCK = threading.Lock()


def home_live_active():
    """首页三账号(9896719./woaihualai666/76084627741)任一直播中返回 True(10s TTL)。"""
    now = time.time()
    if now - _HOME_LIVE_GATE['ts'] < 10:
        return _HOME_LIVE_GATE['v']
    with _HOME_LIVE_GATE_LOCK:
        if now - _HOME_LIVE_GATE['ts'] < 10:
            return _HOME_LIVE_GATE['v']
        try:
            from config import HOME_COOKIE_LIVE_IDS
            from services.data_service import DataService
            ds = DataService()
            v = False
            for lid in HOME_COOKIE_LIVE_IDS:
                if ds.get_current_live_session(lid) is not None:
                    v = True
                    break
        except Exception:
            v = _HOME_LIVE_GATE['v']
        _HOME_LIVE_GATE['v'] = v
        _HOME_LIVE_GATE['ts'] = now
        return v


def is_watching_room(live_id, etype=None):
    """房间是否被监控;etype 给定时再查房间级开关(chat/face/mic/gift,缺省开)。"""
    cfg = get_config()
    if str(live_id) not in [str(x) for x in cfg['rooms']]:
        return False
    if etype:
        try:
            from services.data_service import DataService
            room = DataService().get_live_room(live_id)
            if room and room.watch_config:
                return room.watch_config.get(etype, True)
        except Exception:
            pass
    return True


def match_user(nickname, user_id):
    """返回命中的被监控用户配置。仅按 uid 精确匹配——昵称可被仿冒
    （2026-09-11 实测同昵称仿冒号误触发），昵称不再作为命中依据。"""
    cfg = get_config()
    uid = str(user_id or '')
    if not uid:
        return None
    for u in cfg['users']:
        if u.get('id') and str(u.get('id')) == uid:
            return u
    return None


def _auto_update_name(user, nickname):
    """昵称自动获取：配置里只填了 ID 时，用事件里的真实昵称回填并持久化。"""
    nickname = (nickname or '').strip()
    if not nickname:
        return
    if user.get('name') and user['name'] != user.get('id') and user['name'] != nickname:
        return  # 已有昵称且不同（可能改名），以最新为准继续更新
    if user.get('name') == nickname:
        return
    with _LOCK:
        cfg = get_config()
        for u in cfg['users']:
            if u.get('id') == user.get('id'):
                u['name'] = nickname
                save_config(users=cfg['users'])
                break


_SESSION_GIFT_USERS = {}   # (live_id, session_id) -> set(uid)：本场已触发首礼记录的被监控用户
_SESSION_GIFT_NAMES = {}   # (live_id, uid) -> 显示昵称


def should_notify_first_gift(live_id, session_id, user_id, display_name=''):
    """场次内每个被监控用户仅首次送礼返回 True；后续送礼累计到下播总结。"""
    skey = (str(live_id), str(session_id))
    uid = str(user_id or '')
    if not uid:
        return False
    if not match_user(display_name, uid):
        return False
    users = _SESSION_GIFT_USERS.setdefault(skey, set())
    if uid in users:
        return False
    users.add(uid)
    if display_name:
        _SESSION_GIFT_NAMES[(skey[0], uid)] = display_name
    return True



def flush_session_gifts(live_id, session_id, anchor_name=''):
    """场次结束：把被监控用户本场送出的所有礼物逐条存入运行日志（带时间戳）。"""
    from services.data_service import DataService
    from models.database import GiftMessage
    skey = (str(live_id), str(session_id))
    uids = _SESSION_GIFT_USERS.pop(skey, set())
    if not uids:
        return 0
    ds = DataService()
    session = ds.get_session()
    written = 0
    try:
        for uid in sorted(uids):
            rows = (session.query(
                        GiftMessage.gift_name,
                        GiftMessage.gift_count,
                        GiftMessage.gift_price,
                        GiftMessage.total_value,
                        GiftMessage.created_at)
                    .filter(GiftMessage.live_id == str(live_id),
                            GiftMessage.live_session_id == int(session_id),
                            GiftMessage.user_id == uid)
                    .order_by(GiftMessage.created_at)
                    .all())
            if not rows:
                continue
            lines = []
            total = 0
            for r in rows:
                t = r.created_at.strftime('%H:%M:%S') if r.created_at else ''
                value = int(r.total_value or 0) or int((r.gift_price or 0) * (r.gift_count or 0))
                total += value
                lines.append('{} 【{}×{}】累计{}钻'.format(t, (r.gift_name or '礼物'), int(r.gift_count or 0), value))
            name = _SESSION_GIFT_NAMES.get((skey[0], uid)) or uid
            if len(rows) == 1:
                # 单条礼物:不生成报告,按普通检测卡记录(11-17)
                r = rows[0]
                value = int(r.total_value or 0) or int((r.gift_price or 0) * (r.gift_count or 0))
                append_event('gift', name, anchor_name or str(live_id),
                             '【{}×{}】累计{}钻'.format(r.gift_name or '礼物', int(r.gift_count or 0), value), False)
            else:
                lines.append('合计 【共{}笔】累计{}钻'.format(len(rows), total))
                append_event('gift', name, anchor_name or str(live_id), '\n'.join(lines), False, kind='report')
            written += 1
            _SESSION_GIFT_NAMES.pop((skey[0], uid), None)
        return written
    finally:
        session.close()

_SESSION_CHAT_USERS = {}  # (live_id, session_id) -> set(uid)：本场已触发首条弹幕记录的被监控用户
_SESSION_CHAT_LOGS = {}   # (live_id, session_id, uid) -> [(时间, 弹幕)]：本场全部弹幕
_SESSION_CHAT_NAMES = {}  # (live_id, uid) -> 显示昵称


def should_notify_first_chat(live_id, session_id, user_id, display_name=''):
    """场次内每个被监控用户仅首次弹幕返回 True；后续弹幕累计到下播总结。"""
    skey = (str(live_id), str(session_id))
    uid = str(user_id or '')
    if not uid:
        return False
    if not match_user(display_name, uid):
        return False
    users = _SESSION_CHAT_USERS.setdefault(skey, set())
    if uid in users:
        return False
    users.add(uid)
    if display_name:
        _SESSION_CHAT_NAMES[(skey[0], uid)] = display_name
    return True


def record_session_chat(live_id, session_id, user_id, display_name, time_str, content):
    """累计本场弹幕（每条都记，供下播总结）。"""
    skey = (str(live_id), str(session_id))
    uid = str(user_id or '')
    logs = _SESSION_CHAT_LOGS.setdefault(skey, {}).setdefault(uid, [])
    logs.append((time_str, (content or '')[:50]))
    if len(logs) > 200:
        del logs[:len(logs) - 200]


def flush_session_chats(live_id, session_id, anchor_name=''):
    """场次结束：把被监控用户本场发送的所有弹幕（时间+内容）汇总成一条运行日志。"""
    skey = (str(live_id), str(session_id))
    users = _SESSION_CHAT_USERS.pop(skey, set())
    logs_all = _SESSION_CHAT_LOGS.pop(skey, {})
    if not users:
        return 0
    written = 0
    for uid in sorted(users):
        logs = logs_all.get(uid) or []
        if not logs:
            continue
        name = _SESSION_CHAT_NAMES.get((skey[0], uid)) or uid
        if len(logs) == 1:
            # 单条弹幕:不生成报告,按普通检测卡记录(11-17)
            append_event('chat', name, anchor_name or str(live_id), logs[0][1], False)
        else:
            body = '\n'.join('%s %s' % (t, c) for t, c in logs)
            append_event('chat', name, anchor_name or str(live_id), body, False, kind='report')
        written += 1
        _SESSION_CHAT_NAMES.pop((skey[0], uid), None)
    return written


def maybe_notify(etype, nickname, user_id, live_id, room_name, detail=''):
    """chat/gift/mic 行为入口：命中配置则推送。返回 True 表示触发。

    模板字段（工作任务通知）：
      thing2  任务名  = 被监控用户昵称＞被监控主播昵称
      thing4  描述    = 内容：用户发送的内容
      thing10 备注    = 剩余的通知次数
      time18  提醒时间
    """
    try:
        cfg = get_config()
        if etype not in cfg['events'] or etype not in EVENT_NAMES:
            return False
        if str(live_id) not in [str(x) for x in cfg['rooms']]:
            return False
        # 房间级开关:该房间的此行为类型被关则不推送不记录
        try:
            from services.data_service import DataService
            _room = DataService().get_live_room(live_id)
            if _room and _room.watch_config and not _room.watch_config.get(etype, True):
                return False
        except Exception:
            pass
        user = match_user(nickname, user_id)
        if not user:
            return False

        from api.mini_program import feature_enabled, _send_subscribe_message, get_credit_count

        # 显示昵称：自定义备注 > 事件昵称（自动回填到匹配昵称）> 配置昵称 > ID
        nick = user.get('custom_name') or (nickname or '').strip() or user.get('name') or user.get('id') or '用户'
        if nickname:
            _auto_update_name(user, nickname)

        event_name = EVENT_NAMES[etype]
        now = datetime.now()
        title = (f"{nick}＞{room_name or live_id}")[:20]
        # thing4 描述前缀：礼物=送出：/弹幕=弹幕：/其余=内容：
        _prefix = '送出：' if etype == 'gift' else ('弹幕：' if etype == 'chat' else '内容：')
        desc = (_prefix + (detail or ''))[:20]

        # 命中即记录运行日志；推送开关(feature_enabled)只控制是否推微信，不影响命中记录
        push_allowed = feature_enabled(etype)
        append_event(etype, nick, room_name or live_id, detail or '', push_allowed)

        template_id = cfg_template(etype)
        if not push_allowed or not template_id:
            return False

        from api.mini_program import page_for_etype
        page = page_for_etype(etype)
        sent = 0
        from concurrent.futures import ThreadPoolExecutor
        _subs = get_watch_subscribers(etype)

        # 仅推送陈泽主账号：开启时只推陈泽(63871524957)的行为事件，
        # 其他被监控用户（陈泽陈泽/活着不玩不如死）的事件不推
        from api.mini_program import _load_store
        _store = _load_store()
        _filtered = []
        for _oid in _subs:
            _rec = _store.get(_oid) or {}
            if _rec.get('only_home_streamers', False):
                if str(user_id) != '63871524957':
                    continue
            _filtered.append(_oid)
        _subs = _filtered

        def _send_one(openid):
            # 备注带本次发送后的剩余次数（发送成功会扣 1）
            remain = max(0, get_credit_count(openid) - 1)
            data = {
                'thing2': {'value': title},
                'thing4': {'value': desc},
                'thing10': {'value': f'剩余通知次数：{remain}次'[:20]},
                'time18': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},
            }
            try:
                return 1 if _send_subscribe_message(openid, template_id, page, data,
                                            etype=etype, streamer=nick,
                                            source='behavior') else 0
            except Exception as e:
                logger.warning(f'行为推送失败 openid={openid}: {e}')
                return 0

        if _subs:
            with ThreadPoolExecutor(max_workers=min(128, len(_subs))) as ex:
                for r in ex.map(_send_one, _subs):
                    sent += r
        if sent:
            logger.info(f"行为监控触发: {nick} 在 {room_name or live_id} {event_name} 推送 {sent} 人")
        return sent > 0
    except Exception as e:
        logger.warning(f'behavior_watch.maybe_notify 异常: {e}')
        return False


def clear_events(etype=None):
    """清空行为事件记录；etype 非空时仅删除该类型。返回删除条数。"""
    with _LOCK:
        events = _events_load()
        if etype:
            kept = [e for e in events if e.get('etype') != etype]
            removed = len(events) - len(kept)
            if removed:
                _events_store(kept)
            return removed
        removed = len(events)
        if removed:
            _events_store([])
        return removed


def remove_event(ts):
    """按 ts 删除单条行为事件。返回 1 删除 / 0 未找到。"""
    with _LOCK:
        events = _events_load()
        kept = [e for e in events if e.get('ts') != ts]
        if len(kept) != len(events):
            _events_store(kept)
            return 1
        return 0


def cfg_template(etype):
    """行为类型 -> 模板 ID（chat/gift/mic 共用工作任务通知模板）。"""
    try:
        from api.mini_program import TEMPLATE_IDS
        return TEMPLATE_IDS.get(etype)
    except Exception:
        return None


# ---- 行为事件日志（供小程序运行日志展示，环形 200 条；2026-09-11 起存 MySQL mp_behavior_events 表）----
EVENTS_MAX = 200


def _events_load():
    return mp_mysql_store.behavior_events_all()


def _events_store(events):
    mp_mysql_store.behavior_events_save(events)


def append_event(etype, user_name, room_name, content, success=True, kind='', extra=None):
    """命中监控的行为记录一条事件，运行日志页展示。extra: 附加字段 dict（如人脸的 score/image）。"""
    with _LOCK:
        events = _events_load()
        entry = {
            'ts': int(time.time()),
            'etype': etype,
            'user': (user_name or '')[:40],
            'room': (room_name or '')[:40],
            'content': (content or '')[:1000],
            'success': bool(success),
            'kind': (kind or '')[:20],
        }
        for k, v in (extra or {}).items():
            if k not in entry:
                entry[k] = v
        events.append(entry)
        if len(events) > EVENTS_MAX:
            events = events[-EVENTS_MAX:]
        _events_store(events)


def list_events(etype, limit=50):
    """按类型列事件；etype 为空/None 时返回全部类型。"""
    with _LOCK:
        events = _events_load()
    if etype:
        events = [e for e in events if e.get('etype') == etype]
    events.reverse()
    return events[:max(1, min(int(limit or 50), 200))]


def notify_mic_event(live_id, room_name, partner_room_id=''):
    """房间连麦接入：对绑定该房间的被监控用户推送【连麦检测】。"""
    try:
        cfg = get_config()
        if 'mic' not in cfg['events']:
            return False
        if str(live_id) not in [str(x) for x in cfg['rooms']]:
            return False
        from api.mini_program import feature_enabled, _send_subscribe_message, get_credit_count
        if not feature_enabled('mic'):
            return False
        template_id = cfg_template('mic')
        if not template_id:
            return False
        # 兜底静默（09-18）：WS 精确路径（notify_monitored_mic）最近 600s 内
        # 推过本房间则跳过，防两条连麦推送路径对同一场连麦重复轰炸
        try:
            for k, t in _NOTIFY_MONITORED_MIC_TS.items():
                if k.endswith('_' + str(live_id)) and time.time() - t < 600:
                    return False
        except Exception:
            pass
        now = datetime.now()
        sent = 0
        from concurrent.futures import ThreadPoolExecutor
        _subs = get_watch_subscribers('mic')
        _tasks = []
        for u in cfg['users']:
            display = u.get('custom_name') or u.get('name') or u.get('id') or '用户'
            base = {
                'thing2': {'value': '检测到连麦啦！'[:20]},
                'thing4': {'value': (display + '＞' + (room_name or live_id))[:20]},
                'thing10': {'value': '连麦中'[:20]},
                'time18': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},
            }
            for openid in _subs:
                _tasks.append((display, openid, dict(base)))

        def _send_mic_one(args):
            display, openid, data = args
            remain = max(0, get_credit_count(openid) - 1)
            data['thing10'] = {'value': f'剩余通知次数：{remain}次'[:20]}
            try:
                return 1 if _send_subscribe_message(openid, template_id, 'pages/history/history?type=1', data,
                                               etype='mic', streamer=display, source='behavior') else 0
            except Exception as e:
                logger.warning(f'连麦推送失败 openid={openid}: {e}')
                return 0

        if _tasks:
            with ThreadPoolExecutor(max_workers=min(64, len(_tasks))) as ex:
                for r in ex.map(_send_mic_one, _tasks):
                    sent += r
        if sent:
            append_event('mic', cfg['users'][0].get('name') if cfg['users'] else '', room_name or live_id,
                         '连麦中' + (f'（对端房间 {partner_room_id}）' if partner_room_id else ''), True)
            logger.info(f'连麦检测: {room_name or live_id} 推送 {sent} 人')
        return sent > 0
    except Exception as e:
        logger.warning(f'notify_mic_event 异常: {e}')
        return False


_NOTIFY_MONITORED_MIC_TS = {}


def notify_monitored_mic(uid, live_id, room_name):
    """被监控用户在被监控直播间连麦（WS 消息流检测）——精确推送该用户的连麦提醒。

    与 notify_mic_event 的区别：这里 uid 已和被监控名单匹配，只推「哪个用户
    在哪个房间连麦」这一确定事件，不做 users×subscribers 的笛卡尔积广播。
    同一 uid+房间 600s 内只推一次（连麦持续期间的快照消息不会重复轰炸）。"""
    try:
        cfg = get_config()
        if 'mic' not in cfg['events']:
            return False
        if str(live_id) not in [str(x) for x in cfg['rooms']]:
            return False
        display = ''
        for u in (cfg.get('users') or []):
            if str(u.get('id') or '') == str(uid):
                display = u.get('custom_name') or u.get('name') or str(uid)
                break
        if not display:
            return False
        key = f"{uid}_{live_id}"
        if time.time() - _NOTIFY_MONITORED_MIC_TS.get(key, 0) < 600:
            return False
        from api.mini_program import feature_enabled, _send_subscribe_message, get_credit_count
        if not feature_enabled('mic'):
            return False
        template_id = cfg_template('mic')
        if not template_id:
            return False
        now = datetime.now()
        sent = 0
        from concurrent.futures import ThreadPoolExecutor
        base = {
            'thing2': {'value': '检测到连麦啦！'[:20]},
            'thing4': {'value': (display + '＞' + (room_name or live_id))[:20]},
            'thing10': {'value': '连麦中'[:20]},
            'time18': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},
        }
        _subs = get_watch_subscribers('mic')
        # 收件人过滤(10-18):only_home_streamers=True 只推主账号(63871524957)
        # 的连麦,与弹幕/礼物行为推送同口径(此前连麦路径漏了该过滤)
        from api.mini_program import _load_store as _ls_mic
        _store_mic = _ls_mic()
        _subs = [o for o in _subs
                 if not (_store_mic.get(o) or {}).get('only_home_streamers', False)
                 or uid == '63871524957']

        def _send_one(openid):
            data = dict(base)
            remain = max(0, get_credit_count(openid) - 1)
            data['thing10'] = {'value': f'剩余通知次数：{remain}次'[:20]}
            try:
                return 1 if _send_subscribe_message(openid, template_id, 'pages/history/history?type=1', data,
                                           etype='mic', streamer=display, source='behavior') else 0
            except Exception as e:
                logger.warning(f'连麦推送失败 openid={openid}: {e}')
                return 0

        if _subs:
            with ThreadPoolExecutor(max_workers=min(128, len(_subs))) as ex:
                for r in ex.map(_send_one, _subs):
                    sent += r
        if sent:
            _NOTIFY_MONITORED_MIC_TS[key] = time.time()
            logger.info(f'连麦检测: {display} 在 {room_name or live_id} 连麦，推送 {sent} 人')
        return sent > 0
    except Exception as e:
        logger.warning(f'notify_monitored_mic 异常: {e}')
        return False


def start_linkmic_poller(data_service, interval=25):
    """轮询被监控房间的 enter 接口 linker_map，对比变化触发连麦事件。

    只查正在直播（有进行中场次）的房间：未开播房间 linker_map 恒为空，
    白打的 enter 请求正是 enter 接口被限流的元凶（连麦轮询每分钟空烧
    几十次 enter，拖垮开播检测）。enter 换 reflow 快检代替也行，但
    reflow 响应里无 linker_map，只能查库判断直播中。
    """
    if getattr(start_linkmic_poller, '_started', False):
        return
    start_linkmic_poller._started = True

    def worker():
        from crawler import DouyinLiveWebFetcher
        last_partners = {}
        while True:
            try:
                cfg = get_config()
                for live_id in cfg['rooms']:
                    try:
                        # 未开播（无进行中场次）直接跳过——省下这间房的 enter 请求
                        try:
                            live_now = data_service.get_current_live_session(live_id) is not None
                        except Exception:
                            live_now = False
                        if not live_now:
                            # 连麦状态只在直播中有意义；顺手清理该房的旧对比基线，
                            # 避免跨场次把上场的连麦对端误判为"新连接"
                            if last_partners.get(live_id):
                                last_partners[live_id] = set()
                            continue
                        f = DouyinLiveWebFetcher(live_id=live_id)
                        f._ENTER_API_MAX_RETRIES = 1  # 单次尝试：限流期不阻塞轮询节奏
                        data = f._fetch_room_info_from_enter_api()
                        if not data:
                            continue
                        own = str(data.get('room_id_str') or data.get('room_id') or '')
                        linker = data.get('linker_map') or {}
                        partners = {str(v) for v in linker.values() if str(v) != own}
                        prev = last_partners.get(live_id, set())
                        new_conn = partners - prev
                        last_partners[live_id] = partners
                        if new_conn and prev:
                            room = data_service.get_live_room(live_id)
                            room_name = (room.anchor_name if room else None) or live_id
                            for rid in new_conn:
                                logger.info(f'连麦检测: 房间 {live_id} 新连接 partner={rid}')
                                notify_mic_event(live_id, room_name, rid)
                    except Exception as e:
                        logger.warning(f'连麦轮询房间 {live_id} 失败: {e}')
                        continue
            except Exception as e:
                logger.warning(f'连麦轮询异常: {e}')
            time.sleep(interval)

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    logger.info('连麦轮询线程已启动（仅直播中房间）')


def get_watch_subscribers(etype):

    """开启了对应提醒类型的订阅用户 openid 列表（含额度>0、非免打扰过滤）。

    总开关语义（2026-09-12）：types 含 'live'（首页实时推送开关）是全类型推送的
    主闸——总开关关闭时弹幕/礼物/连麦提醒一并停发，各类型开关只在主闸之上生效。
    """
    from api.mini_program import _load_store
    store = _load_store()
    out = []
    for openid, rec in store.items():
        types = rec.get('types') or []
        if 'live' not in types:
            continue
        if etype not in types:
            continue
        if int(rec.get('credit_count') or 0) <= 0:
            continue
        from api.mini_program import _in_dnd
        if _in_dnd(rec):
            continue
        out.append(openid)
    return out
