"""后端管理面板「微信小程序用户管理」接口（/api/mp-admin/*）。

与小程序公开接口不同，这里的路径不在 app.py before_request 的
`/api/mini-program/` 公开放行前缀内，因此受 Web 登录保护。

数据来源：api/mini_program.py 的订阅存储（subscriptions.json）与
services/push_log.py 的推送日志（data/push_logs.json）。
"""
import time

from flask import Blueprint, request
from sqlalchemy import func

from api.mini_program import (
    TEMPLATE_IDS, TYPE_NAMES, MAX_CREDITS,
    _load_store, _save_store, _STORE_LOCK,
    send_test_message, get_feature_flags, set_feature_flag, ok, fail,
)
from services.push_log import list_push_logs, push_log_stats
from services import mp_mysql_store
from utils.logger import get_logger

logger = get_logger("api_mp_admin")


def init_mp_admin_api(data_service=None):
    bp = Blueprint('mp_admin', __name__, url_prefix='/api/mp-admin')
    ds = data_service

    def name_map():
        """live_id -> anchor_name（用于展示订阅主播名）。"""
        if ds is None:
            return {}
        try:
            rooms = ds.list_live_rooms(include_archived=True) or []
            return {r.live_id: (r.anchor_name or r.live_id) for r in rooms}
        except Exception as e:
            logger.warning(f"查询房间列表失败: {e}")
            return {}

    @bp.route('/summary', methods=['GET'])
    def summary():
        with _STORE_LOCK:
            store = _load_store()
        recs = list(store.values())
        return ok({
            'users': len(store),
            'subscribed': sum(1 for r in recs if r.get('types')),
            'total_credits': sum(int(r.get('credit_count') or 0) for r in recs),
            'push': push_log_stats(),
            'max_credits': MAX_CREDITS,
            'type_names': TYPE_NAMES,
        })

    @bp.route('/users', methods=['GET'])
    def list_users():
        with _STORE_LOCK:
            store = _load_store()
        names = name_map()
        items = []
        for openid, rec in store.items():
            sub_ids = [str(x) for x in (rec.get('subscribed_ids') or [])]
            items.append({
                'openid': openid,
                'nickname': rec.get('nickname') or '',
                'types': rec.get('types') or [],
                'subscribed_ids': sub_ids,
                'subscribed_names': [names.get(i, i) for i in sub_ids],
                'only_home_streamers': bool(rec.get('only_home_streamers', False)),
                'dnd_mode': bool(rec.get('dnd_mode')),
                'dnd_start': rec.get('dnd_start', '22:00'),
                'dnd_end': rec.get('dnd_end', '08:00'),
                'credit_count': int(rec.get('credit_count') or 0),
                'updated_at': int(rec.get('updated_at') or 0),
            })
        items.sort(key=lambda x: -x['updated_at'])
        return ok({'list': items, 'total': len(items), 'streamers': [
            {'id': k, 'name': v} for k, v in names.items()
        ]})

    @bp.route('/users', methods=['POST'])
    def upsert_user():
        """新增/编辑用户订阅记录。body: openid + 各字段（subscribed_ids 可选，缺省保留原值）。"""
        body = request.get_json(silent=True) or {}
        openid = (body.get('openid') or '').strip()
        if not openid:
            return fail(1, '缺少 openid')
        types = [t for t in (body.get('types') or []) if t in TEMPLATE_IDS]
        try:
            credit = max(0, min(int(body.get('credit_count') or 0), MAX_CREDITS))
        except (TypeError, ValueError):
            return fail(1, 'credit_count 格式错误')
        subscribed_ids = body.get('subscribed_ids')
        with _STORE_LOCK:
            store = _load_store()
            prev = store.get(openid) or {}
            ids = [str(x) for x in (prev.get('subscribed_ids') or [])]
            if subscribed_ids is not None:
                ids = [str(x).strip() for x in subscribed_ids if str(x).strip()]
            store[openid] = {
                # nickname/tool_unlocked 不在本表单内：照 upsert_subscription 用 prev 回填，
                # 否则每次面板保存都会把用户昵称清空、隐藏工具重新上锁（历史已两次踩坑）
                'nickname': prev.get('nickname') or '',
                'types': sorted(set(types)),
                'only_home_streamers': bool(body.get('only_home_streamers', False)),
                'dnd_mode': bool(body.get('dnd_mode', False)),
                'dnd_start': body.get('dnd_start') or '22:00',
                'dnd_end': body.get('dnd_end') or '08:00',
                'subscribed_ids': ids,
                'credit_count': credit,
                'user_token': prev.get('user_token') or '',
                'tool_unlocked': bool(prev.get('tool_unlocked') or False),
                'updated_at': int(time.time()),
            }
            _save_store(store)
        return ok({'saved': True, 'openid': openid})

    @bp.route('/users/<openid>', methods=['DELETE'])
    def delete_user(openid):
        with _STORE_LOCK:
            if not mp_mysql_store.user_get_one(openid):
                return fail(1, '用户不存在')
            mp_mysql_store.user_delete_one(openid)
        return ok({'deleted': True})

    @bp.route('/users/<openid>/test', methods=['POST'])
    def test_push(openid):
        with _STORE_LOCK:
            store = _load_store()
            exists = openid in store
        if not exists:
            return fail(1, '用户不存在')
        try:
            sent = send_test_message(openid)
        except Exception as e:
            logger.error(f'测试推送失败 openid={openid}: {e}')
            return fail(1, f'发送异常: {e}')
        if not sent:
            return fail(1, '发送失败，详见推送日志（常见原因：用户未授权/额度不足/模板字段不符）')
        return ok({'sent': True})

    @bp.route('/behavior', methods=['GET'])
    def get_behavior():
        from services.behavior_watch import get_config
        cfg = get_config()
        names = name_map()
        rooms = []
        if ds is not None:
            try:
                for r in (ds.list_live_rooms(include_archived=True) or []):
                    rooms.append({
                        'id': r.live_id,
                        'name': r.anchor_name or r.live_id,
                        'hidden': bool(getattr(r, 'hidden', False)),
                        'watched': str(r.live_id) in [str(x) for x in cfg['rooms']],
                    })
            except Exception as e:
                logger.warning(f'读取房间列表失败: {e}')
        return ok({
            'users': cfg['users'],
            'rooms': rooms,
            'events': cfg['events'],
            'event_names': {'chat': '弹幕', 'mic': '连麦', 'gift': '礼物'},
        })

    @bp.route('/behavior/events/clear', methods=['POST'])
    def clear_behavior_events():
        """清空行为事件记录（可选按类型）。body: {etype?: 'chat'|'gift'|'mic'}"""
        body = request.get_json(silent=True) or {}
        etype = (body.get('etype') or '').strip()
        try:
            from services.behavior_watch import clear_events
            removed = clear_events(etype if etype in ('chat', 'gift', 'mic', 'face') else None)
            return ok({'cleared': True, 'removed': removed})
        except Exception as e:
            logger.error(f'清除行为事件失败: {e}')
            return fail(1, str(e))

    @bp.route('/behavior/users', methods=['POST'])
    def add_behavior_user():
        body = request.get_json(silent=True) or {}
        from services.behavior_watch import add_user
        if add_user(body.get('id'), body.get('name'), body.get('custom_name')):
            return ok({'added': True})
        return fail(1, '参数错误或已存在')

    @bp.route('/behavior/users/rename', methods=['POST'])
    def rename_behavior_user():
        body = request.get_json(silent=True) or {}
        uid = (body.get('id') or '').strip()
        custom_name = str(body.get('custom_name') or '').strip()
        if not uid:
            return fail(1, '缺少 id')
        from services.behavior_watch import rename_user
        if rename_user(uid, custom_name):
            return ok({'id': uid, 'custom_name': custom_name})
        return fail(1, '用户不存在')

    @bp.route('/behavior/users/<uid>', methods=['DELETE'])
    def remove_behavior_user(uid):
        from services.behavior_watch import remove_user
        return ok({'removed': remove_user(uid)})

    @bp.route('/behavior/config', methods=['POST'])
    def set_behavior_config():
        body = request.get_json(silent=True) or {}
        rooms = body.get('rooms')
        events = body.get('events')
        # 字符串会被逐字符拆成单字符列表静默写坏监控配置
        if rooms is not None and not isinstance(rooms, list):
            return fail(1, 'rooms 参数错误')
        if events is not None and not isinstance(events, list):
            return fail(1, 'events 参数错误')
        from services.behavior_watch import save_config
        cfg = save_config(rooms=rooms, events=events)
        return ok({'saved': True, 'rooms': cfg['rooms'], 'events': cfg['events']})

    @bp.route('/rooms/<live_id>/hidden', methods=['POST'])
    def set_room_hidden(live_id):
        body = request.get_json(silent=True) or {}
        if ds is None:
            return fail(1, '服务不可用')
        try:
            ds.update_live_room(live_id, hidden=bool(body.get('hidden')))
            return ok({'live_id': live_id, 'hidden': bool(body.get('hidden'))})
        except Exception as e:
            return fail(1, str(e))

    @bp.route('/behavior/lookup', methods=['GET'])
    def behavior_lookup():
        """按昵称/数字ID搜索已采集的弹幕用户，返回真实数字 user_id。
        （抖音主页的抖音号与消息内的数字 user_id 不同，不能直接填抖音号。）"""
        kw = (request.args.get('kw') or '').strip()
        if not kw:
            return ok({'list': []})
        try:
            from models.database import ChatMessage
            db = ds.get_session()
            try:
                q = db.query(
                    ChatMessage.user_id,
                    ChatMessage.user_name,
                    func.count(ChatMessage.id),
                ).group_by(ChatMessage.user_id, ChatMessage.user_name)
                if kw.isdigit():
                    q = q.filter(ChatMessage.user_id == kw)
                else:
                    q = q.filter(ChatMessage.user_name.like('%' + kw + '%'))
                rows = q.order_by(func.count(ChatMessage.id).desc()).limit(20).all()
            finally:
                db.close()
            return ok({'list': [
                {'id': r[0], 'name': r[1], 'count': int(r[2])} for r in rows
            ]})
        except Exception as e:
            logger.error(f'用户搜索失败: {e}')
            return fail(1, str(e))

    @bp.route('/flags', methods=['GET'])
    def get_flags():
        return ok({'flags': get_feature_flags(), 'type_names': TYPE_NAMES})

    @bp.route('/ad-unlock-today', methods=['GET'])
    def ad_unlock_today():
        """今日场次解锁次数（贡献榜看广告解锁，面板统计显示）。"""
        try:
            return ok({'count': int(mp_mysql_store.ad_unlock_count_today() or 0)})
        except Exception as e:
            logger.error(f"ad-unlock-today 失败: {e}")
            return ok({'count': 0})

    @bp.route('/card-jump-flag', methods=['GET'])
    def card_jump_flag_get():
        """小程序主播卡片点击行为开关：默认开启=跳转直播数据页；关闭=复制抖音号。"""
        try:
            flags = mp_mysql_store.flags_all()
            return ok({'enabled': bool(flags.get('card_jump_live_data', True))})
        except Exception as e:
            logger.error(f"card-jump-flag 读取失败: {e}")
            return ok({'enabled': True})

    @bp.route('/card-jump-flag', methods=['POST'])
    def card_jump_flag_set():
        body = request.get_json(silent=True) or {}
        enabled = bool(body.get('enabled'))
        try:
            from api.mini_program import _FLAGS_LOCK, _FLAGS_MEMO
            with _FLAGS_LOCK:
                flags = mp_mysql_store.flags_all()
                flags['card_jump_live_data'] = bool(enabled)
                mp_mysql_store.flags_save(flags)
                _FLAGS_MEMO['data'] = flags      # 保存后立即刷新 memo（切换即时生效）
                _FLAGS_MEMO['ts'] = time.time()
        except Exception as e:
            logger.error(f"card-jump-flag 保存失败: {e}")
            return fail(1, str(e))
        return ok({'enabled': enabled})

    @bp.route('/flags', methods=['POST'])
    def set_flag():
        body = request.get_json(silent=True) or {}
        etype = (body.get('etype') or '').strip()
        enabled = body.get('enabled')
        if etype not in TEMPLATE_IDS or not isinstance(enabled, bool):
            return fail(1, '参数错误')
        try:
            set_feature_flag(etype, enabled)
        except Exception as e:
            logger.error(f"设置功能开关失败: {e}")
            return fail(1, str(e))
        return ok({'etype': etype, 'enabled': enabled, 'flags': get_feature_flags()})

    @bp.route('/gift-collect', methods=['GET'])
    def gift_collect_status():
        """礼物采集总开关状态（作用范围：除首页账号外所有直播间）。"""
        from services.gift_collect import enabled as _gc_enabled, home_enabled as _gc_home_enabled
        return ok({'enabled': _gc_enabled(), 'home_enabled': _gc_home_enabled()})

    @bp.route('/gift-collect', methods=['POST'])
    def gift_collect_set():
        from services.gift_collect import enabled as _gc_enabled, set_enabled as _gc_set
        data = request.get_json(silent=True) or {}
        result = {}
        if 'enabled' in data:
            result['enabled'] = _gc_set(bool(data.get('enabled')))
        if 'home_enabled' in data:
            from services.gift_collect import set_home_enabled as _gc_home_set
            result['home_enabled'] = _gc_home_set(bool(data.get('home_enabled')))
        if not result:
            result['enabled'] = _gc_set(bool(data.get('enabled', True)))
        return ok(result)

    # ---- 永久免广告（2026-11-28 需求3：后台配置入口，判定优先级最高）----

    def _resolve_ad_user(key):
        """录入键支持 openid 或 ut_ 业务token（小程序通知ID），统一解析为 openid。"""
        key = (key or '').strip()
        if not key:
            return None
        with _STORE_LOCK:
            store = _load_store()
        if key in store:
            return key
        if key.startswith('ut_'):
            from api.mini_program import _openid_by_token
            return _openid_by_token(key) or None
        return None

    @bp.route('/ad-free-users', methods=['GET'])
    def ad_free_users():
        """永久免广告用户列表（含停用的）。"""
        try:
            rows = mp_mysql_store.ad_free_list()
        except Exception as e:
            logger.error(f'查询永久免广告列表失败: {e}')
            return fail(1, str(e))
        with _STORE_LOCK:
            store = _load_store()
        for r in rows:
            rec = store.get(r.get('user_id')) or {}
            r['nickname'] = rec.get('nickname') or ''
        return ok({'list': rows, 'total': len(rows)})

    @bp.route('/users/<key>/ad-free', methods=['POST'])
    def set_user_ad_free(key):
        """授予/停用指定用户永久免广告。key 支持 openid 或 ut_ 通知ID。body: {enabled: bool}"""
        body = request.get_json(silent=True) or {}
        enabled = body.get('enabled')
        if not isinstance(enabled, bool):
            return fail(1, '缺少 enabled 布尔值')
        openid = _resolve_ad_user(key)
        if not openid:
            return fail(1, '未找到用户：请填 openid 或 ut_ 开头的小程序通知ID')
        try:
            mp_mysql_store.ad_free_upsert(openid, enabled)
        except Exception as e:
            logger.error(f'设置永久免广告失败 openid={openid}: {e}')
            return fail(1, str(e))
        return ok({'openid': openid, 'enabled': enabled})

    @bp.route('/ad-unlock-switch', methods=['GET'])
    def get_ad_unlock_switch():
        """贡献榜解锁总开关状态：开=锁死(需看广告解锁)/关=过渡期(全部免广告放行)。"""
        from api.mini_program import ad_unlock_enabled
        return ok({'enabled': ad_unlock_enabled()})

    # ---- 灯牌查询次数：一次广告发放数（2026-12-14，feature_flags fc_ad_bonus）----

    @bp.route('/fc-ad-bonus', methods=['GET'])
    def fc_ad_bonus_get():
        try:
            flags = mp_mysql_store.flags_all()
            return ok({'count': max(1, int(flags.get('fc_ad_bonus', 1) or 1))})
        except Exception as e:
            logger.error(f'fc-ad-bonus 读取失败: {e}')
            return ok({'count': 1})

    @bp.route('/fc-ad-bonus', methods=['POST'])
    def fc_ad_bonus_set():
        """设置灯牌查询看一次广告发放的查询次数（1-100）。"""
        body = request.get_json(silent=True) or {}
        try:
            n = int(body.get('count'))
        except (TypeError, ValueError):
            return fail(1, '次数必须是整数')
        if not (1 <= n <= 100):
            return fail(1, '次数范围 1-100')
        try:
            from api.mini_program import _FLAGS_LOCK, _FLAGS_MEMO
            with _FLAGS_LOCK:
                flags = mp_mysql_store.flags_all()
                flags['fc_ad_bonus'] = n
                mp_mysql_store.flags_save(flags)
                _FLAGS_MEMO['data'] = flags      # 保存后立即刷新 memo（切换即时生效）
                _FLAGS_MEMO['ts'] = time.time()
        except Exception as e:
            logger.error(f'fc-ad-bonus 保存失败: {e}')
            return fail(1, str(e))
        return ok({'count': n})

    @bp.route('/fc-ad-daily-limit', methods=['GET'])
    def fc_ad_daily_limit_get():
        try:
            flags = mp_mysql_store.flags_all()
            n = int(flags.get('fc_ad_daily_limit', 10) or 0)
            return ok({'count': n})
        except Exception as e:
            logger.error(f'fc-ad-daily-limit 读取失败: {e}')
            return ok({'count': 10})

    @bp.route('/fc-ad-daily-limit', methods=['POST'])
    def fc_ad_daily_limit_set():
        """设置每用户单日广告奖励次数上限（0=不限，1-500）。"""
        body = request.get_json(silent=True) or {}
        try:
            n = int(body.get('count'))
        except (TypeError, ValueError):
            return fail(1, '次数必须是整数')
        if not (0 <= n <= 500):
            return fail(1, '范围 0-500（0 表示不限）')
        try:
            from api.mini_program import _FLAGS_LOCK, _FLAGS_MEMO
            with _FLAGS_LOCK:
                flags = mp_mysql_store.flags_all()
                flags['fc_ad_daily_limit'] = n
                mp_mysql_store.flags_save(flags)
                _FLAGS_MEMO['data'] = flags
                _FLAGS_MEMO['ts'] = time.time()
        except Exception as e:
            logger.error(f'fc-ad-daily-limit 保存失败: {e}')
            return fail(1, str(e))
        return ok({'count': n})

    @bp.route('/fc-free-daily', methods=['GET'])
    def fc_free_daily_get():
        try:
            flags = mp_mysql_store.flags_all()
            return ok({'count': max(0, int(flags.get('fc_free_daily', 3) or 0))})
        except Exception as e:
            logger.error(f'fc-free-daily 读取失败: {e}')
            return ok({'count': 3})

    @bp.route('/fc-free-daily', methods=['POST'])
    def fc_free_daily_set():
        """设置每用户单日免费查询次数（0=关闭免费，1-100）。仅当日有效，不累计。"""
        body = request.get_json(silent=True) or {}
        try:
            n = int(body.get('count'))
        except (TypeError, ValueError):
            return fail(1, '次数必须是整数')
        if not (0 <= n <= 100):
            return fail(1, '范围 0-100（0 表示关闭免费额度）')
        try:
            from api.mini_program import _FLAGS_LOCK, _FLAGS_MEMO
            with _FLAGS_LOCK:
                flags = mp_mysql_store.flags_all()
                flags['fc_free_daily'] = n
                mp_mysql_store.flags_save(flags)
                _FLAGS_MEMO['data'] = flags
                _FLAGS_MEMO['ts'] = time.time()
        except Exception as e:
            logger.error(f'fc-free-daily 保存失败: {e}')
            return fail(1, str(e))
        return ok({'count': n})

    @bp.route('/fc-quota-cap', methods=['GET'])
    def fc_quota_cap_get():
        try:
            flags = mp_mysql_store.flags_all()
            return ok({'count': max(0, int(flags.get('fc_quota_cap', 0) or 0))})
        except Exception as e:
            logger.error(f'fc-quota-cap 读取失败: {e}')
            return ok({'count': 0})

    @bp.route('/fc-quota-cap', methods=['POST'])
    def fc_quota_cap_set():
        """设置全局用户查询次数余额上限（对所有用户生效，0=不上限，1-9999）。"""
        body = request.get_json(silent=True) or {}
        try:
            n = int(body.get('count'))
        except (TypeError, ValueError):
            return fail(1, '次数必须是整数')
        if not (0 <= n <= 9999):
            return fail(1, '范围 0-9999（0 表示不上限）')
        try:
            from api.mini_program import _FLAGS_LOCK, _FLAGS_MEMO
            with _FLAGS_LOCK:
                flags = mp_mysql_store.flags_all()
                flags['fc_quota_cap'] = n
                mp_mysql_store.flags_save(flags)
                _FLAGS_MEMO['data'] = flags
                _FLAGS_MEMO['ts'] = time.time()
        except Exception as e:
            logger.error(f'fc-quota-cap 保存失败: {e}')
            return fail(1, str(e))
        return ok({'count': n})

    @bp.route('/fc-quota-switch', methods=['GET'])
    def fc_quota_switch_get():
        """灯牌查询计次总开关：开=计次(看广告得次数，成功扣1)/关=审核过渡期(全部免次数直查)。"""
        try:
            flags = mp_mysql_store.flags_all()
            return ok({'enabled': bool(flags.get('fc_quota_enabled', True))})
        except Exception as e:
            logger.error(f'fc-quota-switch 读取失败: {e}')
            return ok({'enabled': True})

    @bp.route('/fc-quota-switch', methods=['POST'])
    def fc_quota_switch_set():
        body = request.get_json(silent=True) or {}
        enabled = body.get('enabled')
        if not isinstance(enabled, bool):
            return fail(1, '缺少 enabled 布尔值')
        try:
            from api.mini_program import _FLAGS_LOCK, _FLAGS_MEMO
            with _FLAGS_LOCK:
                flags = mp_mysql_store.flags_all()
                flags['fc_quota_enabled'] = enabled
                mp_mysql_store.flags_save(flags)
                _FLAGS_MEMO['data'] = flags      # 保存后立即刷新 memo（切换即时生效）
                _FLAGS_MEMO['ts'] = time.time()
        except Exception as e:
            logger.error(f'fc-quota-switch 保存失败: {e}')
            return fail(1, str(e))
        return ok({'enabled': enabled})

    @bp.route('/ad-unlock-switch', methods=['POST'])
    def set_ad_unlock_switch():
        """切换解锁总开关（过渡期=提审版本免广告放行；审核通过后锁死恢复看广告解锁）。"""
        from api.mini_program import set_ad_unlock_enabled
        body = request.get_json(silent=True) or {}
        enabled = body.get('enabled')
        if not isinstance(enabled, bool):
            return fail(1, '缺少 enabled 布尔值')
        return ok({'enabled': set_ad_unlock_enabled(enabled)})

    @bp.route('/custom-notify', methods=['POST'])
    def custom_notify_send():
        """后台自定义通知：用工作任务模板向指定用户或全部推送用户发送自定义通知。"""
        data = request.get_json(silent=True) or {}
        title = (data.get('title') or '').strip()[:20]
        desc = (data.get('desc') or '').strip()[:20]
        openid_list = data.get('openids') or []
        if not title or not desc:
            return fail(1, '请填写任务名和描述')
        # page 可选：不填则通知不带进入小程序入口（纯文本提醒，2026-12-12 用户定调）
        page = (data.get('page') or '').strip()

        from api.mini_program import _send_subscribe_message, _load_store, _STORE_LOCK, TEMPLATE_IDS
        from concurrent.futures import ThreadPoolExecutor
        template_id = TEMPLATE_IDS.get('task')
        if not template_id:
            return fail(1, 'task 模板未配置')

        with _STORE_LOCK:
            store = _load_store()

        if not openid_list:
            openid_list = [oid for oid, rec in store.items() if 'live' in (rec.get('types') or [])]

        now = __import__('datetime').datetime.now()
        sent = 0

        skipped = 0

        def _in_dnd(rec):
            """免打扰模式开启且当前时刻在时段内（支持跨夜窗口如 22:00-08:00）。"""
            if not (rec.get('dnd_mode') or 0):
                return False
            s = (rec.get('dnd_start') or '').strip()
            e = (rec.get('dnd_end') or '').strip()
            if not (s and e) or s == e:
                return False
            try:
                sh, sm = map(int, s.split(':')[:2])
                eh, em = map(int, e.split(':')[:2])
            except Exception:
                return False
            cur = now.hour * 60 + now.minute
            sv, ev = sh * 60 + sm, eh * 60 + em
            return (sv <= cur <= ev) if sv <= ev else (cur >= sv or cur <= ev)

        def _send(openid):
            nonlocal skipped
            rec = store.get(openid) or {}
            # 跳过额度为 0（2026-12-12 用户定调）
            if int(rec.get('credit_count') or 0) <= 0:
                skipped += 1
                return 0
            # 跳过免打扰时段内的用户（2026-12-12 用户定调）
            if _in_dnd(rec):
                skipped += 1
                return 0
            remain = max(0, int(rec.get('credit_count') or 0) - 1)
            d = {
                'thing2': {'value': title[:20]},
                'thing4': {'value': desc[:20]},
                'thing10': {'value': f'剩余通知次数：{remain}次'[:20]},
                'time18': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},
            }
            try:
                return 1 if _send_subscribe_message(openid, template_id, page, d,
                                                    etype='task', streamer=title, source='admin') else 0
            except Exception as e:
                logger.warning(f'自定义通知发送失败 openid={openid}: {e}')
                return 0

        if openid_list:
            with ThreadPoolExecutor(max_workers=min(64, len(openid_list))) as ex:
                for r in ex.map(_send, openid_list):
                    sent += r

        return ok({'sent': sent, 'total': len(openid_list), 'skipped': skipped})

    @bp.route('/push-logs/<int:ts>', methods=['DELETE'])
    def delete_push_log(ts):
        """按时间戳删除单条推送日志。"""
        try:
            from services.push_log import remove_push_log
            return ok({'removed': remove_push_log(ts)})
        except Exception as e:
            return fail(1, str(e))

    @bp.route('/behavior/events/<int:ts>', methods=['DELETE'])
    def delete_behavior_event(ts):
        """按时间戳删除单条行为事件。"""
        try:
            from services.behavior_watch import remove_event
            return ok({'removed': remove_event(ts)})
        except Exception as e:
            return fail(1, str(e))

    @bp.route('/behavior/events', methods=['GET'])
    def list_behavior_events():
        etype = (request.args.get('etype') or '').strip()
        limit = request.args.get('limit', 100)
        try:
            from services.behavior_watch import list_events
            lst = list_events(etype if etype in ('chat', 'gift', 'mic', 'face') else None, limit)
            return ok({'list': lst, 'total': len(lst)})
        except Exception as e:
            return fail(1, str(e))

    @bp.route('/push-logs/clear', methods=['POST'])
    def clear_push_logs():
        """清空推送日志（可选按类型）。body: {etype?: 'live'|'chat'|'gift'|...}"""
        body = request.get_json(silent=True) or {}
        etype = (body.get('etype') or '').strip()
        from api.mini_program import TEMPLATE_IDS
        try:
            from services.push_log import clear_push_logs as _clear
            removed = _clear(etype if etype in TEMPLATE_IDS else None)
            return ok({'cleared': True, 'removed': removed})
        except Exception as e:
            logger.error(f'清除推送日志失败: {e}')
            return fail(1, str(e))

    @bp.route('/push-logs', methods=['GET'])
    def push_logs():
        limit = request.args.get('limit', 100)
        openid = (request.args.get('openid') or '').strip() or None
        etype = (request.args.get('etype') or '').strip() or None
        success = request.args.get('success')
        success = None if success in (None, '', 'all') else success == '1'
        try:
            logs = list_push_logs(limit=limit, openid=openid, etype=etype, success=success)
        except (TypeError, ValueError):
            return fail(1, 'limit 格式错误')
        return ok({'list': logs, 'total': len(logs)})

    return bp
