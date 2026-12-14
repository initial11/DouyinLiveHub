"""
微信小程序接口路由（对接反编译小程序 wxdae0ca5be12d9e6c）

响应信封统一为: {"code": 0, "data": {...}}，code === 0 视为成功。
签名头 X-Timestamp/X-Nonce/X-Sign/X-Sign-Version 由小程序自行计算，
本后端为自建服务，直接忽略签名校验（只记录日志）。

数据来源：DouyinLiveHub MySQL（live_rooms / live_sessions / gift_messages /
chat_messages / room_stats / user_contributions）。

使用方法（app.py 中）:
    from api.mini_program import init_mini_program_api
    mini_bp = init_mini_program_api(data_service, room_manager)
    app.register_blueprint(mini_bp)
并在 before_request 的登录保护中放行 /api/ping /api/get_openid /api/bootstrap
/api/status /api/history /api/mini-program/* 这些公开路径。
"""
import hashlib
import json
import os
import threading
import time
import uuid
from datetime import timedelta, datetime

import requests
from flask import Blueprint, request, jsonify, make_response, session, g
from sqlalchemy import func, and_

from models.database import (
    LiveRoom, LiveSession, GiftMessage, ChatMessage, RoomStats,
    UserContribution, SystemEvent, CHINA_TZ, get_china_now,
)
from services import mp_mysql_store
from utils.logger import get_logger
from utils.ttl_cache import TTLCache

logger = get_logger("api_mini_program")

# 热点接口共享数据缓存：200 人并发请求的是同一份数据，没必要每请求都打 MySQL。
# targets 只与 DB 状态有关，与用户无关；history 按 (live_id, offset) 分片缓存。
_shared_targets_cache = TTLCache(maxsize=64)
_history_cache = TTLCache(maxsize=256)
# 单场战报聚合缓存（key=场次ID）：贡献榜页 30s 轮询是最大热区，
# DB 聚合（礼物汇总/榜单排序）是主要开销，与用户无关的部分按场次共享；
# 广告闸（contrib_locked/ranking 摘除）与用户相关，必须在缓存外按请求单独算。
_session_report_cache = TTLCache(maxsize=512)


# ---------------------------------------------------------------------------
# 微信订阅消息（连麦/人脸/弹幕/礼物/开播）
# 凭据 WX_SECRET 仅在后端使用，切勿下发到小程序前端。
# 可通过环境变量覆盖：WX_APPID / WX_SECRET / SUBSCRIBE_STORE_PATH
# ---------------------------------------------------------------------------
WX_APPID = os.environ.get('WX_APPID', 'wx26b2b1cebc7e0ca9')
WX_SECRET = os.environ.get('WX_SECRET', 'e0d5516ab07eeb63d1f283b144f727ce')

# 提醒类型 -> 订阅消息模板 ID（作品提醒已删除，人脸检测改推人脸类型）
TEMPLATE_IDS = {
    'live': '0hjjBnJTYGEMy9L-aCNjD9kUSqZy0Ne1fZwNpzl2x8Y',   # 开播
    'mic':  '4oYZ6xgxRaUxDwN8jgGqOJ9PcnGh2U9tiSblm2azqds',   # 连麦
    'face': '4oYZ6xgxRaUxDwN8jgGqOJ9PcnGh2U9tiSblm2azqds',   # 人脸
    'chat': '4oYZ6xgxRaUxDwN8jgGqOJ9PcnGh2U9tiSblm2azqds',   # 弹幕
    'gift': '4oYZ6xgxRaUxDwN8jgGqOJ9PcnGh2U9tiSblm2azqds',   # 礼物
    'task': '4oYZ6xgxRaUxDwN8jgGqOJ9PcnGh2U9tiSblm2azqds',   # 工作任务通知（测试推送用）
}

TYPE_NAMES = {
    'live': '开播', 'mic': '连麦', 'face': '人脸',
    'chat': '弹幕', 'gift': '礼物',
}

# 每个用户可累计的通知次数（额度）上限。每次「增加次数」授权成功 +1，最多到 MAX_CREDITS。
MAX_CREDITS = 9999

# 「首页主播」固定名单（live_id/抖音号）。
# 用户开启 only_home_streamers（仅推送首页主播）时，只推送这些账号的事件。
HOME_STREAMER_IDS = ['9896719.', 'woaihualai666', '76084627741']
# 「仅推送陈泽主账号」开关（only_home_streamers，字段名沿用旧配置）的作用对象：
# 开启时只推这个账号的通知；关闭时 HOME_STREAMER_IDS 全部跟随总开关推送
MAIN_STREAMER_ID = '9896719.'

# 提醒类型全局功能开关（总闸）：后台可整体禁用某类提醒，
# 关闭后 notify_event 直接跳过该类型，所有用户均不再收到推送。
# 独立文件存储，缺省全部开启。
_FLAGS_PATH = os.environ.get(
    'FEATURE_FLAGS_PATH',
    os.path.join(os.path.dirname(os.path.abspath(__file__)), 'feature_flags.json'),
)
_FLAGS_LOCK = threading.RLock()  # 2026-12-13 可重入锁：memo 后 _load_flags 内部也持锁，Lock 会在 get_feature_flags/set_feature_flag 路径自死锁（战报接口被小程序请求槽排队拖死）


_FLAGS_MEMO = {'data': None, 'ts': 0.0}

def _load_flags():
    """flags 存 MySQL mp_kv 表。2026-12-13 加 5 秒进程内缓存：
    小程序卡片点击每次实时拉开关（用户要求立即生效），无缓存时每次点击都打一次
    MySQL——加 5s memo 后高频点击只读内存；面板保存时立即刷新 memo，体验不变。"""
    now = time.time()
    with _FLAGS_LOCK:
        if _FLAGS_MEMO['data'] is not None and now - _FLAGS_MEMO['ts'] < 5.0:
            return _FLAGS_MEMO['data']
        flags = mp_mysql_store.flags_all()
        _FLAGS_MEMO['data'] = flags
        _FLAGS_MEMO['ts'] = now
        return flags


def feature_enabled(etype):
    if etype not in TEMPLATE_IDS:
        return False
    with _FLAGS_LOCK:
        flags = _load_flags()
    return bool(flags.get(etype, True))


def set_feature_flag(etype, enabled):
    if etype not in TEMPLATE_IDS:
        raise ValueError('unknown etype')
    with _FLAGS_LOCK:
        flags = _load_flags()
        flags[etype] = bool(enabled)
        mp_mysql_store.flags_save(flags)
        _FLAGS_MEMO['data'] = flags   # 保存后立即刷新 memo（面板生效零延迟）
        _FLAGS_MEMO['ts'] = time.time()
    return bool(enabled)


def get_feature_flags():
    with _FLAGS_LOCK:
        flags = _load_flags()
    out = {t: bool(flags.get(t, True)) for t in TEMPLATE_IDS}
    # 小程序主播卡片点击行为开关（2026-12-13）：默认开启=跳转直播数据页；关闭=复制抖音号
    out['card_jump_live_data'] = bool(flags.get('card_jump_live_data', True))
    return out


# ---------------------------------------------------------------------------
# 贡献榜广告解锁（2026-11-28 需求1/3）
# 指定主播场次观看激励视频一次即解锁该场次贡献榜（mp_ad_session_unlocks，按
# openid×场次幂等）；后台可给指定用户配置永久免广告（mp_ad_free_users，判定
# 优先级最高）。其他主播场次零影响。
AD_UNLOCK_ROOMS = {'9896719.', 'woaihualai666'}  # 陈泽- / 陈泽陈泽
# 这些场次默认对全部用户解锁贡献榜（不看广告）——2026-12-10 陈泽 1323 场次数据受
# 当晚故障影响不完整，运营决策直接放开；后续场次如需同策略往集合里加 session_id
AD_UNLOCK_ALL_SESSION_IDS = {1323, 1329}


def ad_unlock_enabled():
    """解锁总开关（过渡/锁死双态）：mp_kv feature_flags 的 ad_unlock_contrib（缺省开=锁死态）。
    关=过渡期，所有用户免广告无需解锁（供提审版本过渡）；开=按场次看广告解锁。"""
    try:
        with _FLAGS_LOCK:
            return bool(_load_flags().get('ad_unlock_contrib', True))
    except Exception:
        return True


def set_ad_unlock_enabled(enabled):
    """写解锁总开关（保留 feature_flags 内其他键）。"""
    with _FLAGS_LOCK:
        flags = _load_flags()
        flags['ad_unlock_contrib'] = bool(enabled)
        mp_mysql_store.flags_save(flags)
    return bool(enabled)


def contrib_ad_locked(openid, live_id, session_id):
    """贡献榜是否锁定。判定顺序：永久免广告（最高）> 场次已解锁 > 锁定。
    openid 为空（未带登录态的访问）按锁定处理，防止绕过广告。"""
    if live_id not in AD_UNLOCK_ROOMS:
        return False
    if not ad_unlock_enabled():
        return False
    # 指定场次对全部用户默认解锁（运营决策，绕过广告闸）
    if session_id in AD_UNLOCK_ALL_SESSION_IDS:
        return False
    if not openid:
        return True
    try:
        free = mp_mysql_store.ad_free_get(openid)
        if free and free.get('status') and free.get('is_permanent_free_ad'):
            return False
        if mp_mysql_store.ad_session_unlock_get(openid, session_id):
            return False
    except Exception as e:
        logger.warning(f'贡献榜解锁判定异常 openid={openid} session={session_id}: {e}')
        return True
    return True


def _render_message_data(etype, streamer_name, detail, now, remaining=None, title=None):
    """订阅消息 data 字段，按模板关键词 key 精确生成。

    各模板的「备注」字段统一显示 剩余通知次数：N（本次发送扣减后的实际剩余次数）；
    remaining=None 时回退到原 detail 文案（测试推送不走此函数，不受影响）。

    开播模板 0hjj...：thing1=达人名称 / thing5=直播主题 / thing4=备注 / time3=开播时间。
    连麦/人脸/弹幕/礼物模板 4oYZ...：thing2=任务名 / thing4=描述 / thing10=备注 / time18=提醒时间。
    """
    remark = (f'剩余通知次数：{remaining}次' if remaining is not None else str(detail or ''))
    if etype == 'live':
        return {
            'thing1': {'value': (streamer_name or '主播')[:20]},     # 达人名称
            'thing5': {'value': ((title or '').strip() or '主播开播啦')[:20]},  # 直播主题（真实标题，取不到回退默认）
            'thing4': {'value': remark[:20]},                        # 备注
            'time3': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},     # 开播时间
        }
    # 人脸检测（4oYZ 模板）：任务名对齐连麦的【】格式，描述=目标＞命中直播间
    title = '【人脸通知】' if etype == 'face' else ('【连麦通知】' if etype == 'mic' else TYPE_NAMES.get(etype, '提醒') + '提醒')
    desc = ('陈泽＞' + (streamer_name or '主播')) if etype == 'face' else (streamer_name or '主播')
    return {
        'thing2': {'value': title[:20]},
        'thing4': {'value': desc[:20]},
        'thing10': {'value': remark[:20]},
        'time18': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},
    }


# ---- 微信服务端 API ----
# 微信 API 共享连接池（2026-12-12）：登录风暴下每次 code2session 都新建
# TCP+TLS 握手（100-300ms），几百并发握手把 gevent worker 的 GIL 锁死(554)。
# 共享 Session + keep-alive：握手一次长期复用，风暴期 CPU 从握手降到传输。
_WX_SESSION = requests.Session()
_WX_SESSION.mount('https://', requests.adapters.HTTPAdapter(
    pool_connections=64, pool_maxsize=64, max_retries=1))
_WX_SESSION.mount('http://', requests.adapters.HTTPAdapter(
    pool_connections=16, pool_maxsize=16))
_ACCESS_TOKEN_CACHE = {'token': None, 'expires_at': 0}
_ACCESS_TOKEN_LOCK = threading.Lock()


def _wechat_access_token():
    with _ACCESS_TOKEN_LOCK:
        if _ACCESS_TOKEN_CACHE['token'] and time.time() < _ACCESS_TOKEN_CACHE['expires_at'] - 60:
            return _ACCESS_TOKEN_CACHE['token']
    try:
        r = _WX_SESSION.get('https://api.weixin.qq.com/cgi-bin/token', params={
            'grant_type': 'client_credential',
            'appid': WX_APPID,
            'secret': WX_SECRET,
        }, timeout=10)
    except requests.RequestException:
        # 同 exchange_openid：连接异常文本含 secret，不得下发或明文入库
        logger.error('获取 access_token 连接失败（微信接口不可达）')
        raise RuntimeError('微信接口连接失败，请稍后重试')
    data = r.json()
    token = data.get('access_token')
    if not token:
        raise RuntimeError('获取 access_token 失败: %s' % data)
    with _ACCESS_TOKEN_LOCK:
        _ACCESS_TOKEN_CACHE['token'] = token
        _ACCESS_TOKEN_CACHE['expires_at'] = time.time() + int(data.get('expires_in', 7200))
    return token


def exchange_openid(code):
    """wx.login 的 code 换真实 openid（code2session）。"""
    if not WX_APPID or not WX_SECRET:
        raise RuntimeError('未配置 WX_APPID/WX_SECRET')
    try:
        r = _WX_SESSION.get('https://api.weixin.qq.com/sns/jscode2session', params={
            'appid': WX_APPID,
            'secret': WX_SECRET,
            'js_code': code,
            'grant_type': 'authorization_code',
        }, timeout=10)
    except requests.RequestException:
        # requests 连接异常的文本含完整 URL（带 appid/secret），绝不能下发或明文入库。
        # 明细只打服务端日志（logger 全局有 secret= 脱敏）。
        logger.error('code2session 连接失败（微信接口不可达）')
        raise RuntimeError('微信接口连接失败，请稍后重试')
    data = r.json()
    openid = data.get('openid')
    if not openid:
        raise RuntimeError('code2session 失败: %s' % data.get('errmsg', data))
    return openid


def _detected_events_map(live_ids, lo, hi):
    """查 system_events 里 event_type=detected（开播命中）事件，按 live_id 分组返回。"""
    out = {}
    ids = [str(x) for x in (live_ids or []) if x]
    if not ids:
        return out
    try:
        from services.data_service import DataService
        db = DataService().get_session()
        try:
            rows = (db.query(SystemEvent)
                    .filter(SystemEvent.live_id.in_(ids),
                            SystemEvent.event_type == 'detected',
                            SystemEvent.created_at >= lo,
                            SystemEvent.created_at <= hi)
                    .all())
        finally:
            db.close()
        for r in rows:
            out.setdefault(str(r.live_id), []).append(r.created_at)
    except Exception as e:
        logger.warning(f'查询 detected 事件失败: {e}')
    for k in out:
        out[k].sort()
    return out


def _nearest_detected(detected_list, start_time):
    """[start-10分钟, start+10秒] 窗口内离 start_time 最近的命中时刻；无则 None。"""
    if not start_time:
        return None
    cands = [c for c in (detected_list or [])
             if start_time - timedelta(minutes=10) <= c <= start_time + timedelta(seconds=10)]
    if not cands:
        return None
    return min(cands, key=lambda c: abs((c - start_time).total_seconds()))


# 微信接口连接复用：省去每条消息的 TCP+TLS 握手；连接池按并发数扩容
_WX_SESSION = requests.Session()
_WX_SESSION.mount('https://', requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=128))


def _send_subscribe_message(openid, template_id, page, data,
                            etype='', streamer='', source='event', detail='',
                            update_credit=True, ts=None):
    token = _wechat_access_token()
    url = 'https://api.weixin.qq.com/cgi-bin/message/subscribe/send?access_token=%s' % token
    payload = {
        'touser': openid,
        'template_id': template_id,
        'data': data,
        'miniprogram_state': 'formal',
    }
    if page:
        payload['page'] = page
    # page 缺省时整个字段不进 payload：微信渲染为纯文本通知，卡片无进入小程序入口
    # （2026-12-12 后台自定义通知要求：不带页面=纯提醒）
    resp = _WX_SESSION.post(url, json=payload, timeout=10).json()
    if resp.get('errcode') in (40001, 40014, 42001):
        # access_token 失效（他处刷新/微信侧吊销）：清缓存重取后原地重发一次，
        # 否则缓存期内（最长约2小时）所有推送持续失败
        with _ACCESS_TOKEN_LOCK:
            _ACCESS_TOKEN_CACHE['token'] = ''
            _ACCESS_TOKEN_CACHE['expires_at'] = 0
        url = 'https://api.weixin.qq.com/cgi-bin/message/subscribe/send?access_token=%s' % _wechat_access_token()
        resp = _WX_SESSION.post(url, json=payload, timeout=10).json()
    if resp.get('errcode') == -1:
        # 微信侧系统繁忙：自动重试一次
        time.sleep(0.3)
        resp = _WX_SESSION.post(url, json=payload, timeout=10).json()
    success = resp.get('errcode') == 0
    if not success:
        logger.warning(f'订阅消息发送失败 openid={openid} errcode={resp.get("errcode")} errmsg={resp.get("errmsg")}')
        if resp.get('errcode') == 43101:
            # 43101 = 用户拒绝/微信侧订阅额度已用尽：微信不再接受该模板的推送，
            # 本地剩余额度数字与真实状态已不一致——清零，让小程序首页显示 0 并引导重新授权
            try:
                if mp_mysql_store.user_credit_get(openid) > 0:
                    mp_mysql_store.user_credit_set(openid, 0)
                    logger.info(f'openid={openid} 收到 43101，本地通知额度已清零以对齐微信侧')
            except Exception as e:
                logger.warning(f'43101 额度清零失败 openid={openid}: {e}')
    elif source != 'test' and update_credit:
        # 实际发送成功才扣减通知额度（每次 -1，最低 0）；手动测试推送不扣。
        # notify_event 走并行批量路径(update_credit=False)，由调用方一次落账
        try:
            mp_mysql_store.user_credit_decrement(openid, 1, 0)
        except Exception as e:
            logger.warning(f'通知额度扣减失败 openid={openid}: {e}')
    try:
        from services.push_log import append_push_log
        append_push_log(openid, etype or '', template_id, page, success,
                        errcode=resp.get('errcode'), errmsg=resp.get('errmsg'),
                        streamer=streamer, source=source, detail=detail, ts=ts,
                        title=(data.get('thing5') or {}).get('value', '') if etype == 'live' else '')
    except Exception as e:
        logger.warning(f'推送日志记录失败: {e}')
    return success


# ---- 订阅关系存储（2026-09-11 起存 MySQL mp_users 表，线程安全；原 subscriptions.json 保留为迁移前备份）----
_STORE_PATH = os.environ.get(
    'SUBSCRIBE_STORE_PATH',
    os.path.join(os.path.dirname(os.path.abspath(__file__)), 'subscriptions.json'),
)
_STORE_LOCK = threading.Lock()


def _load_store():
    return mp_mysql_store.users_all()


def _save_store(store):
    mp_mysql_store.users_save(store)


def _check_token(openid, body):
    """写接口归属校验：请求带了 userToken 就必须与该 openid 在 store 里的 token 一致。

    兼容策略：不带 token 的旧客户端暂放行（避免版本断崖）；前端带上后即受保护。
    返回 None=通过，str=拒绝原因。"""
    token = (body.get('userToken') or body.get('token') or '').strip()
    if not token:
        return None
    try:
        with _STORE_LOCK:
            rec = mp_mysql_store.user_get_one(openid) or {}
            saved = rec.get('user_token') or ''
            if not saved:
                # 存量用户 token 缺失（升级前老用户/曾被整条重建覆盖）：收养请求
                # 带来的 get_openid 签发 token（ut_ 前缀），之后校验即恢复。
                if rec and token.startswith('ut_'):
                    rec['user_token'] = token
                    rec['updated_at'] = int(time.time())
                    mp_mysql_store.user_upsert_one(openid, rec)
                return None
            if saved != token:
                # token 不一致：以最新请求为准收养覆盖（多端互踢、历史丢 token 均自愈）
                rec['user_token'] = token
                rec['updated_at'] = int(time.time())
                mp_mysql_store.user_upsert_one(openid, rec)
    except Exception as e:
        logger.warning(f"token 校验异常 openid={openid}: {e}")
        return '身份校验异常，请稍后重试'
    return None


def upsert_subscription(openid, types, only_home_streamers=None, dnd_mode=False,
                        dnd_start='22:00', dnd_end='08:00', subscribed_ids=None):
    """合并语义：types 只增不减（关闭某类走 toggle_remove_type），避免多页面/多端互相覆盖。"""
    with _STORE_LOCK:
        prev = mp_mysql_store.user_get_one(openid) or {}
        ids = prev.get('subscribed_ids') or []
        if subscribed_ids is not None:
            ids = [str(x) for x in subscribed_ids]
        merged = sorted(set(prev.get('types') or []) | set(t for t in (types or []) if t in TEMPLATE_IDS))
        mp_mysql_store.user_upsert_one(openid, {
            'types': merged,
            # 「仅推送陈泽主账号」：请求未显式携带（None）时保留原值（默认 False），
            # 避免首页类型同步等其它上报路径把后台/设置页改过的开关刷回默认
            'only_home_streamers': bool(prev.get('only_home_streamers', False))
            if only_home_streamers is None else bool(only_home_streamers),
            'dnd_mode': bool(dnd_mode),
            'dnd_start': dnd_start or '22:00',
            'dnd_end': dnd_end or '08:00',
            # 每用户订阅的主播列表（media 页开关）；未传时保留原值
            'subscribed_ids': ids,
            # 用户昵称（登录后上报，供后台订阅列表展示）；未传新值时保留原值
            'nickname': prev.get('nickname') or '',
            # user_token 同理必须保留：整条重建会抹掉 get_openid 写入的令牌
            'user_token': prev.get('user_token') or '',
            # 隐藏工具解锁标记同理保留：否则首页 onShow 同步会把它抹掉，密码每次重输
            'tool_unlocked': bool(prev.get('tool_unlocked')),
            # 保留已累计的通知次数，避免「上报订阅类型」把额度清零
            'credit_count': int(prev.get('credit_count') or 0),
            'updated_at': int(time.time()),
        })


def authorize_subscription(openid, platform_result):
    """「增加次数」：用户每次同意订阅授权（accept）+1 次额度，上限 MAX_CREDITS。

    返回与上一版小程序 /message-authorizations 一致的字段，供前端直接展示。
    """
    with _STORE_LOCK:
        rec = mp_mysql_store.user_get_one(openid) or {
            'types': [],
            'only_home_streamers': False,
            'dnd_mode': False,
            'dnd_start': '22:00',
            'dnd_end': '08:00',
        }
        credit_count = int(rec.get('credit_count') or 0)
        limit_reached = credit_count >= MAX_CREDITS
        credit_added = False
        if platform_result == 'accept' and not limit_reached:
            credit_count += 1
            credit_added = True
        rec['credit_count'] = credit_count
        rec['updated_at'] = int(time.time())
        mp_mysql_store.user_upsert_one(openid, rec)
    return {
        'accepted': platform_result == 'accept',
        'creditAdded': credit_added,
        'availableCreditCount': credit_count,
        'messageCreditLimit': MAX_CREDITS,
        'limitReached': limit_reached,
    }


def get_credit_count(openid):
    return mp_mysql_store.user_credit_get(openid)


def notify_count(openid=None):
    if openid:
        rec = mp_mysql_store.user_get_one(openid) or {}
        return int(rec.get('credit_count') or 0)
    with _STORE_LOCK:
        store = _load_store()
    return sum(1 for rec in store.values() if rec.get('types'))


# ---- 「增加次数」接口限流：每用户 1s 冷却 + 全局滑动窗口 ----
# authorize 每次调用都会读写 subscriptions.json，集中点击会造成文件写入风暴。
_AUTHORIZE_COOLDOWN = 1
_AUTHORIZE_GLOBAL_LIMIT = 30
_AUTHORIZE_TS = {}
_AUTHORIZE_GLOBAL = []
_AUTHORIZE_LIMIT_LOCK = threading.Lock()


def _authorize_allow(openid):
    """True=放行；False=触发限流（同一用户 1s 内重复点击 / 全局每分钟超 30 次）。"""
    now = time.time()
    with _AUTHORIZE_LIMIT_LOCK:
        if now - _AUTHORIZE_TS.get(openid, 0) < _AUTHORIZE_COOLDOWN:
            return False
        while _AUTHORIZE_GLOBAL and now - _AUTHORIZE_GLOBAL[0] > 60:
            _AUTHORIZE_GLOBAL.pop(0)
        if len(_AUTHORIZE_GLOBAL) >= _AUTHORIZE_GLOBAL_LIMIT:
            return False
        _AUTHORIZE_TS[openid] = now
        _AUTHORIZE_GLOBAL.append(now)
        if len(_AUTHORIZE_TS) > 5000:
            cutoff = now - 3600
            for k in [k for k, v in _AUTHORIZE_TS.items() if v < cutoff]:
                _AUTHORIZE_TS.pop(k, None)
        return True


# ---- 事件触发发送（供 room_manager / ws_handler 调用）----
_LAST_SENT = {}
_LAST_SENT_LOCK = threading.Lock()
# 全局粗节流：同一(类型, 主播)在窗口内只走一次完整发送流程，避免高频事件反复读文件
_LAST_ATTEMPT = {}
_LAST_ATTEMPT_LOCK = threading.Lock()


def _parse_hhmm(text):
    hh, mm = text.split(':')
    return int(hh) * 60 + int(mm)


def _in_dnd(rec):
    if not rec.get('dnd_mode'):
        return False
    try:
        now = datetime.now()
        cur = now.hour * 60 + now.minute
        start = _parse_hhmm(rec.get('dnd_start', '22:00'))
        end = _parse_hhmm(rec.get('dnd_end', '08:00'))
        if start <= end:
            return start <= cur <= end
        return cur >= start or cur <= end
    except Exception:
        return False


def page_for_etype(etype):
    """推送跳转页按类型落 history 对应 tab(11-17):live→0 mic→1 chat→2 gift→3 face→4。"""
    return {
        'mic': 'pages/history/history?type=1',
        'chat': 'pages/history/history?type=2',
        'gift': 'pages/history/history?type=3',
        'face': 'pages/history/history?type=4',
    }.get(etype, 'pages/index/index')


def notify_event(etype, streamer_name='', streamer_id='', detail='',
                 page=None, throttle_seconds=300, title=None,
                 event_time=None, skip_streamer_filter=False):
    """主播发生指定类型事件时，向已订阅该类型的用户发送订阅消息。返回发送条数。

    event_time：事件真实发生时刻（datetime），开播推送传入「检测命中」时刻，
    使微信通知里的开播时间与小程序记录口径一致；缺省为调用时刻。"""
    if not page:
        if etype == 'live':
            # 开播通知直达实时数据页。2026-12-12：携带 session_id 锁定具体场次——
            # 之前带 live_id，战报页按'最新场次'加载，通知晚点/场次切换后会串场(用户报告)。
            # 无进行中场次时回退 live_id（下播后同路径返回最近场次=历史数据）
            try:
                _sess_id = mp_mysql_store.live_session_current_id(str(streamer_id or ''))
            except Exception:
                _sess_id = None
            if _sess_id:
                page = ('pages/live_session_detail/live_session_detail?session_id='
                        + str(_sess_id))
            else:
                page = ('pages/live_session_detail/live_session_detail?live_id='
                        + str(streamer_id or ''))
        else:
            page = page_for_etype(etype)
    if etype not in TEMPLATE_IDS:
        return 0
    # 全局功能总闸：后台禁用该类型时直接跳过
    if not feature_enabled(etype):
        logger.info(f'提醒类型 {etype} 已被后台禁用，跳过推送')
        return 0
    # 全局粗节流：同一(类型, 主播)在窗口内只处理一次
    akey = (etype, streamer_id or '')
    with _LAST_ATTEMPT_LOCK:
        last_attempt = _LAST_ATTEMPT.get(akey, 0)
        if time.time() - last_attempt < throttle_seconds:
            return 0
        _LAST_ATTEMPT[akey] = time.time()

    template_id = TEMPLATE_IDS[etype]
    with _STORE_LOCK:
        store = _load_store()
    # 推送时间口径：优先用事件真实发生时刻（如开播=检测命中时刻），并带秒显示
    now = event_time if event_time is not None else datetime.now()
    event_ts = int(event_time.timestamp()) if event_time is not None else None
    sent = 0
    tasks = []
    for openid, rec in store.items():
        rec_types = rec.get('types') or []
        # 总开关主闸（2026-09-12）：types 无 'live'（首页实时推送关闭）时全类型停发
        if 'live' not in rec_types:
            continue
        if etype not in rec_types:
            continue
        # 「仅推送陈泽主账号」：开启时只推主账号的通知；
        # 关闭时首页账号跟随推送总开关定死推送（不受传媒监控页订阅开关影响），
        # 非首页账号仍按用户在传媒监控页的订阅开关（subscribed_ids）过滤
        streamer_key = str(streamer_id or '')
        if not skip_streamer_filter:
            # 人脸检测等「被监控行为」类事件绕过主播订阅过滤：
            # 语义是陈泽出现在勾选的任意直播间，与连麦/弹幕/礼物同一收件人口径
            # 语义修正(2026-10-04):only_home_streamers 只管首页三账号内部分流,
            # 传媒主播一律按用户订阅列表(subscribed_ids)推送,与该开关无关
            if streamer_key in HOME_STREAMER_IDS:
                if rec.get('only_home_streamers', False) and streamer_key != MAIN_STREAMER_ID:
                    continue
            else:
                # 非首页主播必须被用户在传媒监控页订阅才推送（空列表 = 不推）
                if streamer_key not in [str(x) for x in (rec.get('subscribed_ids') or [])]:
                    continue
        if _in_dnd(rec):
            continue
        # 通知额度用尽：跳过发送
        credit_before = int(rec.get('credit_count') or 0)
        if credit_before <= 0:
            continue
        key = (openid, etype, streamer_id or '')
        with _LAST_SENT_LOCK:
            last = _LAST_SENT.get(key, 0)
            if time.time() - last < throttle_seconds:
                continue
        # 备注显示本条发出后的实际剩余次数（发送成功后额度扣 1）
        data = _render_message_data(etype, streamer_name, detail, now,
                                    remaining=max(0, credit_before - 1), title=title)
        tasks.append((openid, key, data))
    if not tasks:
        return 0
    # 并行发送（128 路，配合连接池 pool_maxsize=128；微信侧无每秒硬限制，-1 自动重试兜底）
    # 额度批量落账避免每条一次磁盘读写
    from concurrent.futures import ThreadPoolExecutor
    sent = 0
    successes = []
    with ThreadPoolExecutor(max_workers=128) as pool:
        futures = {pool.submit(
            _send_subscribe_message, oid, template_id, page, dt,
            etype=etype, streamer=streamer_name, source='event',
            detail=detail, update_credit=False, ts=event_ts): (oid, key)
            for oid, key, dt in tasks}
        for fut, (oid, key) in futures.items():
            try:
                ok_sent = fut.result()
            except Exception as e:
                logger.warning(f'订阅消息发送异常 openid={oid}: {e}')
                ok_sent = False
            if ok_sent:
                sent += 1
                successes.append((oid, key))
    if successes:
        try:
            mp_mysql_store.users_credits_decrement_many([oid for oid, _ in successes], 1, 0)
        except Exception as e:
            logger.warning(f'推送额度批量落账失败: {e}')
        with _LAST_SENT_LOCK:
            for oid, key in successes:
                _LAST_SENT[key] = time.time()
    return sent


def send_test_message(openid, page='pages/index/index'):
    """向单个用户发送一条测试订阅消息（用开播模板）。"""
    template_id = TEMPLATE_IDS.get('task')
    if not template_id:
        return False
    now = datetime.now()
    data = {
        'thing2': {'value': '测试推送'[:20]},
        'thing4': {'value': '收到此消息说明推送正常'[:20]},
        'thing10': {'value': '手动测试不消耗次数'[:20]},
        'time18': {'value': now.strftime('%Y-%m-%d %H:%M:%S')},
    }
    return _send_subscribe_message(openid, template_id, page, data,
                                   etype='task', streamer='推送测试', source='test')


# ---------------------------------------------------------------------------
# 响应工具
# ---------------------------------------------------------------------------

def ok(data=None):
    """成功信封。"""
    return jsonify({"code": 0, "data": data if data is not None else {}})


def fail(code=1, msg="error"):
    return jsonify({"code": code, "msg": msg, "data": None})


def _iso(dt):
    # 输出带空格分隔的时间（isoformat 的 T 分隔符对小程序展示不友好）
    return dt.strftime('%Y-%m-%d %H:%M:%S') if dt else None


def _ts(dt):
    """毫秒时间戳，小程序多处按时间戳展示。"""
    return int(dt.timestamp() * 1000) if dt else None


# ---------------------------------------------------------------------------
# 数据组装
# ---------------------------------------------------------------------------

def _resolve_anchor_id(data_service, live_id):
    """主播 ID（douyin 的 anchor/uid）。live_rooms 里是 anchor_id，可能为空，回退 live_id。"""
    room = data_service.get_live_room(live_id)
    if room:
        return room.anchor_id or live_id
    return live_id


def _hd_avatar(url):
    """把抖音 100x100 头像替换成 720x720，小程序端展示更清晰。"""
    if not url:
        return url
    return url.replace('/100x100/', '/720x720/')


def build_streamer_item(data_service, room_manager, room, current_session):
    """把 live_rooms 一行映射成小程序 /api/status 列表项。"""
    is_live = bool(current_session and current_session.status == 'live')

    # 监控线程是否活跃
    monitored = room_manager.active_rooms.get(room.live_id) if room_manager else None
    is_monitor_alive = bool(monitored and getattr(monitored, 'thread', None) and monitored.thread.is_alive())

    # 直播战报状态：正在直播且监控在线 => ready，否则 blocked
    live_report_status = 'ready' if (is_live and is_monitor_alive) else 'blocked'
    blocked_reason = None if live_report_status == 'ready' else (
        '未开播' if not is_live else '监控未在线'
    )

    checked_at = room.updated_at or room.last_connect_time or room.created_at

    return {
        'id': room.live_id,
        'name': room.anchor_name,
        'avatar': _hd_avatar(getattr(room, 'avatar_url', None)),
        'avatar_url': _hd_avatar(getattr(room, 'avatar_url', None)),
        'douyin_id': room.live_id,
        'live_state': 1 if is_live else 0,
        'linkmic_presence': 0,
        'checked_at': _iso(checked_at),
        'live_report_status': live_report_status,
        'live_report_blocked_reason': blocked_reason,
        'node_ip': None,
        'weight': 0,
    }


def build_session_report(data_service, session_obj, room):
    """把一场 live_sessions 映射成小程序单场战报对象。"""
    live_id = session_obj.live_id
    sid = session_obj.id

    # 统计快照：限定在本场次生命周期内取最新一条（room_stats 无 session_id，
    # 按时间窗归属；之前按 live_id 取最新导致历史场次拿到当前直播场次的累计观看）
    latest_stats = data_service.get_latest_stats_between(
        live_id, session_obj.start_time, session_obj.end_time
    )

    # 贡献榜（按礼物聚合）
    contributors = data_service.get_session_contributors(live_id, sid, limit=50) or []

    # Top 礼物 / Top 弹幕
    top_gift_msgs = data_service.get_session_messages(sid, 'gift', limit=100, offset=0) or []
    top_chat_msgs = data_service.get_session_messages(sid, 'chat', limit=100, offset=0) or []

    # 聚合 top_gifts（按礼物名称）
    gift_agg = {}
    for g in top_gift_msgs:
        key = g.get('gift_name') or '未知礼物'
        if key not in gift_agg:
            gift_agg[key] = {
                'gift_name': key,
                'gift_count': 0,
                'diamond_count': 0,
                'user_count': 0,
            }
        gift_agg[key]['gift_count'] += int(g.get('gift_count') or 0)
        gift_agg[key]['diamond_count'] += float(g.get('diamond_count') or 0)
        gift_agg[key]['user_count'] += 1
    top_gifts = sorted(gift_agg.values(), key=lambda x: x['diamond_count'], reverse=True)[:20]
    for g in top_gifts:
        g['gift_id'] = None
        g['gift_key'] = g['gift_name']
        g['gift_icon'] = None
        g['gift_user_count'] = g.pop('user_count')

    # 用户数（弹幕去重用户 + 礼物去重用户）
    chat_user_ids = {m.get('user_id') for m in top_chat_msgs if m.get('user_id')}
    gift_user_ids = {m.get('user_id') for m in top_gift_msgs if m.get('user_id')}

    started = session_obj.start_time
    ended = session_obj.end_time
    hit = _nearest_detected(
        _detected_events_map(
            [session_obj.live_id],
            started - timedelta(minutes=10) if started else datetime.now(),
            started + timedelta(seconds=10) if started else datetime.now(),
        ).get(str(session_obj.live_id)),
        started,
    ) if started else None

    # 主播名
    anchor_name = session_obj.anchor_name or (room.anchor_name if room else '')

    return {
        # 基础标识
        'live_id': live_id,
        'session_id': sid,
        'streamer_id': (room.anchor_id or live_id) if room else live_id,
        'streamer': anchor_name,
        'uid': room.anchor_id if room else None,
        'name': anchor_name,
        'owner_name': anchor_name,
        'display_name': anchor_name,
        'live_title': None,
        'description': None,
        # 时间
        'live_started_at': _iso(started),
        'started_at': _iso(started),
        'started_at_ts': _ts(started),
        'detected_at': _iso(hit),
        'detected_at_ts': _ts(hit),
        'live_ended_at': _iso(ended),
        'ended_at': _iso(ended),
        'started_late': False,
        # 人气
        'total_viewers_max': session_obj.peak_viewer_count or 0,
        'online_count_max': session_obj.peak_viewer_count or 0,
        'total_viewers_current': latest_stats.current_user_count if latest_stats else 0,
        'online_count_current': latest_stats.current_user_count if latest_stats else 0,
        'total_viewers': int((latest_stats.total_user_count or 0) if latest_stats else 0),
        'gift_user_count': len(gift_user_ids),
        'follower_start': session_obj.follower_count_start,
        'follower_end': session_obj.follower_count_end,
        'new_followers': int(session_obj.follower_count_end - session_obj.follower_count_start) if (session_obj.follower_count_start is not None and session_obj.follower_count_end is not None) else None,
        'new_fansclub': int(session_obj.fansclub_end - session_obj.fansclub_start) if (session_obj.fansclub_start is not None and session_obj.fansclub_end is not None) else None,
        'online_count_avg': 0,
        # 礼物 / 弹幕 / 点赞
        'gift_diamond_total': float(session_obj.total_income or 0),
        'diamond_total': float(session_obj.total_income or 0),
        'total_value': float(session_obj.total_income or 0),
        'gift_count': int(session_obj.total_gift_count or 0),
        'total_count': int(session_obj.total_gift_count or 0),
        'chat_count': int(session_obj.total_chat_count or 0),
        'chat_user_count': len(chat_user_ids),
        'like_count_estimated': int(session_obj.total_like_count or 0),
        'like_count_max': int(session_obj.total_like_count or 0),
        # 榜单
        'ranking': [
            {
                'rank': i + 1,
                'user_id': c.get('user_id'),
                'user_name': c.get('nickname') or c.get('user_name'),
                'nickname': c.get('nickname') or c.get('user_name'),
                'user_avatar': c.get('user_avatar'),
                'avatar_url': c.get('user_avatar'),
                'contribution_value': float(c.get('contribution_value') or 0),
                'total_value': float(c.get('contribution_value') or 0),
                'gift_count': int(c.get('gift_count') or 0),
                'like_count': int(c.get('like_count') or 0),
                'fans_club_level': int(c.get('fans_club_level') or 0),
                'user_level': int(c.get('user_level') or 0),
                'honor_icon': c.get('honor_icon'),
                'user_sec_uid': c.get('user_sec_uid'),
            }
            for i, c in enumerate(contributors)
        ],
        'top_gifts': top_gifts,
        'top_comments': [
            {
                'user_id': m.get('user_id'),
                'user_name': m.get('nickname'),
                'nickname': m.get('nickname'),
                'content': m.get('content'),
                'user_level': int(m.get('user_level') or 0),
                'fans_club_level': int(m.get('fans_club_level') or 0),
                'event_time': m.get('created_at'),
            }
            for m in top_chat_msgs[:50]
        ],
        # 其它（DouyinLiveHub 未采集，占位）
        'star_guard_ranking': [],
        'win_count': 0,
        'win_count_text': '0',
        'connection_status': 'connected',
        'current_status': session_obj.status,
        'process_restarted': False,
        'restart_interrupted': False,
        'restart_recovered': False,
        'reconnect_count': room.reconnect_count if room else 0,
        'message_activity_status': 'ok',
        'missing_live_id': False,
        'fans_before': 0,
        'fans_after': 0,
        'fans_increment': 0,
        'fans_unavailable': True,
        'fansclub_metrics_unavailable': True,
        'active_fans_count': 0,
        'like_event_count': int(session_obj.total_like_count or 0),
        'gift_event_count': int(session_obj.total_gift_count or 0),
        'chat_event_count': int(session_obj.total_chat_count or 0),
        'link_mic_count': 0,
        'link_mic_event_count': 0,
        'link_mic': False,
        'linkmic_gift_receivers': [],
        'emoji_count': 0,
        'mystery_users': [],
        'lucky_winners': [],
        'urls': [],
        'total_users': len(chat_user_ids | gift_user_ids),
        'tracked_user_count': len(chat_user_ids | gift_user_ids),
    }


# ---------------------------------------------------------------------------
# 接口鉴权（2026-09-17）：业务 token + X-Sign + X-Timestamp
# openid 不再对外输出：一律由 token 服务端反查，客户端上送的 openid 字段强制覆盖。
# 签名 = md5(MP_SIGN_SALT + token + ts)；/get_openid 登录接口 token 段为空串；
# ts 秒级 ±300s。旧版客户端过渡：无签名头放行原逻辑，mp_auth_strict.flag 后收紧。
# ---------------------------------------------------------------------------
MP_SIGN_SALT = os.environ.get('MP_SIGN_SALT', 'zmxzs2026signv1')
MP_TS_WINDOW = 300
# 人脸命中截图访问口令（<image> 组件无法携带签名头，走 key 校验；与前端 config.FACE_IMAGE_KEY 一致）
FACE_IMAGE_KEY = os.environ.get('FACE_IMAGE_KEY', 'czface-6m2k9x')
_TOKEN_INDEX = {}
_TOKEN_INDEX_TS = [0.0]
_DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'data')


def _mp_sign_expected(token, ts):
    return hashlib.md5((MP_SIGN_SALT + str(token) + str(ts)).encode('utf-8')).hexdigest()


def _openid_by_token(token):
    """token -> openid（2026-12-12 改为单行索引直查 O(1)）。

    旧实现：每 60s（或缓存未命中时）全表重建 token 索引——登录风暴下
    users_all 缓存被登录写不停失效，导致鉴权门每请求全表重载 1826 行
    ORM，api worker 被打满（22:36-23:45 两次 554 的根因）。
    新实现：DB 按 user_token 索引单行查询（idx_mp_users_user_token），
    命中结果缓存在内存（token 与 openid 映射稳定，无 TTL 需求）。"""
    if not token:
        return None
    if token in _TOKEN_INDEX:
        return _TOKEN_INDEX.get(token)
    try:
        oid = mp_mysql_store.user_get_openid_by_token(token)
    except Exception as e:
        logger.warning(f'token 查询失败: {e}')
        return None
    if oid:
        _TOKEN_INDEX[token] = oid
    return oid


_NONCE_SEEN = {}
_NONCE_LOCK = threading.Lock()


def _mp_sign_check(token, ts, sign, headers):
    """签名校验（v2 带nonce防重放 / v1 兼容 / sign_v2_only.flag 弃用老版）。
    返回错误消息或 None。"""
    ver = headers.get('X-Sign-Version') or ''
    if ver == 'v2':
        nonce = headers.get('X-Nonce') or ''
        if not nonce:
            return '缺少 X-Nonce'
        expect = hashlib.md5((MP_SIGN_SALT + str(token) + str(ts) + str(nonce)).encode('utf-8')).hexdigest()
        if sign != expect:
            return '签名校验失败'
        with _NONCE_LOCK:
            now = time.time()
            if nonce in _NONCE_SEEN and now - _NONCE_SEEN[nonce] < MP_TS_WINDOW + 60:
                return '重复请求'
            _NONCE_SEEN[nonce] = now
            if len(_NONCE_SEEN) > 20000:
                cut = now - (MP_TS_WINDOW + 60)
                for k in [k for k, v in _NONCE_SEEN.items() if v < cut]:
                    _NONCE_SEEN.pop(k, None)
        return None
    if os.path.exists(os.path.join(_DATA_DIR, 'sign_v2_only.flag')):
        return '锟斤拷'
    if sign != _mp_sign_expected(token, ts):
        return '签名校验失败，请重新打开小程序'
    return None


def _decrypt_request_body(request, ts, headers):
    """解密前端加密的 POST body（X-Body-Encoding: rc4-hex 的 {"d":hex} 包装）。
    解出明文 JSON 后替换 wsgi 输入流，handler 的 get_json 即读到明文。
    必须在任何 get_json 之前调用（新前端请求在网关里此处才首次触碰 body）。"""
    if headers.get('X-Body-Encoding') != 'rc4-hex':
        return None
    import io as _io
    try:
        raw_body = request.get_data() or b''
        wrapper = json.loads(raw_body.decode('utf-8'))
        if not (isinstance(wrapper, dict) and wrapper.get('d')):
            return None
        key = hashlib.md5((MP_SIGN_SALT + 'body' + str(ts) + (headers.get('X-Nonce') or '')).encode('utf-8')).digest()
        raw = bytes.fromhex(str(wrapper.get('d')))
        s = list(range(256))
        j = 0
        for i in range(256):
            j = (j + s[i] + key[i % len(key)]) % 256
            s[i], s[j] = s[j], s[i]
        i = j = 0
        out = bytearray()
        for byte in raw:
            i = (i + 1) % 256
            j = (j + s[i]) % 256
            s[i], s[j] = s[j], s[i]
            out.append(byte ^ s[(s[i] + s[j]) % 256])
        plain = bytes(out).decode('utf-8')
        json.loads(plain)  # 校验明文合法
        # flask 3.x：get_data 缓存在 _cached_data、get_json 缓存在 _cached_json，
        # 直接覆盖为明文并强制重新解析（此前 get_json 缓存的是加密包装体）
        real_req = request._get_current_object()
        real_req._cached_data = plain.encode('utf-8')
        real_req._cached_json = (Ellipsis, Ellipsis)
        return None
    except Exception as e:
        logger.warning(f'请求体解密失败 path={request.path}: {e}')
        return '请求体解密失败'


# ---------------------------------------------------------------------------
# Blueprint
# ---------------------------------------------------------------------------

def init_mini_program_api(data_service, room_manager):
    bp = Blueprint('mini_program', __name__, url_prefix='/api')

    @bp.before_request
    def _mp_auth_gate():
        try:
            if os.path.exists(os.path.join(_DATA_DIR, 'mp_auth_off.flag')):
                return None
        except Exception:
            pass
        if request.method == 'OPTIONS':
            return None
        path = request.path or ''
        if path == '/api/ping':
            return None  # 存活探针，无敏感数据
        if path == '/api/mini-program/face-image':
            # 人脸命中截图：<image> 组件直连，仅 key 校验
            if (request.args.get('key') or '') != FACE_IMAGE_KEY:
                return jsonify({'code': 404, 'msg': 'not found'}), 404
            return None
        ts = request.headers.get('X-Timestamp') or ''
        sign = request.headers.get('X-Sign') or ''
        if not ts or not sign:
            # 旧版客户端过渡通道：维持原有放行逻辑；strict 旗标出现后一律 401
            try:
                if os.path.exists(os.path.join(_DATA_DIR, 'mp_auth_strict.flag')):
                    return jsonify({'code': 401, 'msg': '锟斤拷'}), 401
            except Exception:
                pass
            return None
        try:
            ts_i = int(ts)
        except Exception:
            return jsonify({'code': 401, 'msg': '时间戳非法'}), 401
        if abs(time.time() - ts_i) > MP_TS_WINDOW:
            logger.warning(f'鉴权拒绝 path={path} reason=时间戳过期 ts={ts}')
            return jsonify({'code': 401, 'msg': '请求已过期，请重试'}), 401
        if path == '/api/get_openid':
            _err = _mp_sign_check('', ts, sign, request.headers)
            if _err:
                return jsonify({'code': 401, 'msg': _err}), 401
            _derr = _decrypt_request_body(request, ts, request.headers)
            if _derr:
                return jsonify({'code': 401, 'msg': _derr}), 401
            return None
        token = request.headers.get('X-Token') or ''
        if not token:
            # 兼容 Authorization: Bearer <token>（对齐竞品规范，下一版前端切换）
            _auth = request.headers.get('Authorization') or ''
            if _auth.startswith('Bearer '):
                token = _auth[7:].strip()
        if not token:
            body0 = request.get_json(silent=True)
            if isinstance(body0, dict):
                token = body0.get('userToken') or ''
        if not token:
            # 此处不能碰 request.args（会缓存查询串），手动解析原文
            from urllib.parse import parse_qsl
            for k, v in parse_qsl(request.environ.get('QUERY_STRING', '')):
                if k == 'userToken':
                    token = v
                    break
        if not token:
            logger.warning(f'鉴权拒绝 path={path} reason=无token')
            return jsonify({'code': 401, 'msg': '签名校验失败，请重新打开小程序'}), 401
        _err = _mp_sign_check(token, ts, sign, request.headers)
        if _err:
            logger.warning(f'鉴权拒绝 path={path} reason={_err} token_tail=...{(token or "")[-8:]}')
            return jsonify({'code': 401, 'msg': _err}), 401
        _derr = _decrypt_request_body(request, ts, request.headers)
        if _derr:
            return jsonify({'code': 401, 'msg': _derr}), 401
        openid = _openid_by_token(token)
        if not openid:
            logger.warning(f'鉴权拒绝 path={path} reason=token无效(登录态) token_tail=...{token[-8:]}')
            return jsonify({'code': 401, 'msg': '登录态失效，请重新打开小程序'}), 401
        # openid 服务端定版：body / query 一律覆盖为 token 对应的真实 openid
        body = request.get_json(silent=True)
        if isinstance(body, dict):
            body['openid'] = openid
            body['userToken'] = token
        from urllib.parse import parse_qsl, urlencode
        pairs = parse_qsl(request.environ.get('QUERY_STRING', ''), keep_blank_values=True)
        pairs = [(k, openid if k == 'openid' else v) for k, v in pairs]
        if not any(k == 'openid' for k, _v in pairs):
            pairs.append(('openid', openid))
        # app 级 before_request 提前读过 query_string/args（werkzeug 按版本
        # 不同会冻结在实例缓存里），这里在真实 request 对象上把三处缓存
        # 全部注入为改写后值，handler 无论走哪种读取路径都拿到真实 openid
        try:
            real = request._get_current_object()
        except Exception:
            real = request
        qs = urlencode(pairs)
        real.environ['QUERY_STRING'] = qs
        try:
            from werkzeug.datastructures import ImmutableMultiDict
            real.__dict__['query_string'] = qs
            real.__dict__['args'] = ImmutableMultiDict(pairs)
        except Exception:
            pass
        return None

    @bp.route('/ping', methods=['GET'])
    def ping():
        return ok({'pong': True, 'time': int(time.time())})

    @bp.route('/get_openid', methods=['POST'])
    def get_openid():
        """小程序 wx.login 拿 code 换 openid（真实 code2session）。未配置凭据时退化为确定性桩。"""
        body = request.get_json(silent=True) or {}
        code = body.get('code') or ''
        if not WX_APPID or not WX_SECRET:
            openid = 'mp_' + hashlib.md5(code.encode('utf-8')).hexdigest()[:24]
        else:
            try:
                openid = exchange_openid(code)
            except Exception as e:
                logger.error(f"code2session 失败: {e}")
                return fail(1, '登录状态获取失败，请稍后重试')
        user_token = 'ut_' + uuid.uuid4().hex
        expires_at = int(time.time()) + 30 * 24 * 3600
        # token 落库：登录热路径单行 upsert（全表读写在登录风暴下会冻结 HTTP，2026-12-10）
        # 用户昵称（微信 2021 后 getUserProfile 收紧，头像昵称填写能力由前端
        # 头像昵称填写组件收集后随登录上报；不传则不动已存的）
        nickname = (body.get('nickname') or '').strip()[:30] or None
        try:
            with _STORE_LOCK:
                mp_mysql_store.user_upsert_login(openid, user_token, nickname)
        except Exception as e:
            logger.warning(f"user_token 落库失败 openid={openid}: {e}")
        _TOKEN_INDEX[user_token] = openid
        # openid 不再对外下发；旧版客户端（无签名头）过渡期保留，新版只给 token
        resp = {'userToken': user_token, 'expiresAt': expires_at}
        if not request.headers.get('X-Sign'):
            resp['openid'] = openid
        return ok(resp)

    @bp.route('/bootstrap', methods=['GET'])
    def bootstrap():
        """运行时配置：广告位 + 订阅模板。广告位留空（未接微信广告），模板返回真实 ID。"""
        try:
            flags = get_feature_flags()
        except Exception:
            flags = {}
        return ok({
            'rewardedAd': {'adUnitId': ''},
            'featureFlags': flags,
            'templates': {
                'liveStart': {'id': TEMPLATE_IDS.get('live', ''), 'page': 'pages/index/index'},
                'task': {'id': TEMPLATE_IDS.get('live', ''), 'page': 'pages/help/help'},
            },
        })

    @bp.route('/mini-program/subscribe', methods=['POST'])
    def mini_program_subscribe():
        """上报某用户当前开启的提醒类型与设置（供后端事件触发时发送）。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = body.get('openid') or ''
            if not openid:
                return fail(1, '缺少 openid')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            nickname = (body.get('nickname') or '').strip()[:30]
            types = body.get('types') or []
            upsert_subscription(
                openid,
                types,
                only_home_streamers=body.get('only_home_streamers'),
                dnd_mode=body.get('dnd_mode', False),
                dnd_start=body.get('dnd_start', '22:00'),
                dnd_end=body.get('dnd_end', '08:00'),
            )
            # 昵称与 types 分开存：subscribe 是全量上报，昵称只在用户改动时传
            if nickname:
                with _STORE_LOCK:
                    rec = mp_mysql_store.user_get_one(openid)
                    if rec is not None and rec.get('nickname') != nickname:
                        rec['nickname'] = nickname
                        rec['updated_at'] = int(time.time())
                        mp_mysql_store.user_upsert_one(openid, rec)
            return ok({'saved': True, 'types': sorted(set(types))})
        except Exception as e:
            logger.error(f"/api/mini-program/subscribe 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/authorize', methods=['POST'])
    def mini_program_authorize():
        """「增加次数」：用户在小程序里同意一次订阅授权后，给该用户 +1 次通知额度。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            if not openid:
                return fail(1, '缺少 openid')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            platform_result = body.get('platformResult') or body.get('result') or 'reject'
            return ok(authorize_subscription(openid, platform_result))
        except Exception as e:
            logger.error(f"/api/mini-program/authorize 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/subscribe/test', methods=['POST'])
    def mini_program_subscribe_test():
        """给指定用户发一条测试订阅消息（用开播模板，真实发送）。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = body.get('openid') or ''
            if not openid:
                return fail(1, '缺少 openid')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            if send_test_message(openid):
                return ok({'sent': True, 'availableCreditCount': get_credit_count(openid)})
            return fail(1, '发送失败：请先在首页完成订阅授权并确保通知次数大于 0')
        except Exception as e:
            logger.error(f"/api/mini-program/subscribe/test 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/status', methods=['GET'])
    def status():
        """监控列表 + 开播状态（index 页 / media 页共用）。

        传 ?openid= 时，notify_count 返回该用户累计的通知次数（额度）；
        不传时返回全局订阅用户数（兼容旧调用）。

        并发优化：targets/live_count 为全体用户共享数据，走 5s TTL 缓存，
        高并发时 DB 查询从每请求一次降为每 5 秒一次。
        """
        try:
            def _build_shared():
                rooms = data_service.list_live_rooms() or []
                targets = []
                live_count = 0
                for room in rooms:
                    if getattr(room, 'archived_at', None) or room.status == 'archived':
                        continue
                    if getattr(room, 'hidden', False):
                        continue
                    cur = data_service.get_current_live_session(room.live_id)
                    item = build_streamer_item(data_service, room_manager, room, cur)
                    if item['live_state'] == 1:
                        live_count += 1
                    targets.append(item)
                # 按权重/名称排序：在播优先，其次按名称（排序必须在缓存前完成，
                # 缓存对象禁止原地修改，否则会污染其他请求的数据）
                targets.sort(key=lambda x: (-x['live_state'], x['name'] or ''))
                return {'targets': targets, 'live_count': live_count}

            shared = _shared_targets_cache.get_or_set('targets', 5.0, _build_shared)
            targets = shared['targets']
            live_count = shared['live_count']
            openid = (request.args.get('openid') or '').strip()
            return ok({
                'targets': targets,
                'streamers': targets,
                'live_count': live_count,
                'notify_count': notify_count(openid) if openid else notify_count(),
            })
        except Exception as e:
            logger.error(f"/api/status 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/history', methods=['GET'])
    def history():
        """直播回放列表（历史场次）。query: type / v / offset。

        并发优化：回放列表对全体用户是同一份数据，按 (live_id, offset)
        走 15s TTL 缓存，避免每次分页请求都重查 200 场次并逐条解析主播 ID。
        """
        try:
            offset = int(request.args.get('offset', 0) or 0)
            live_id = request.args.get('live_id') or request.args.get('streamer_id')

            def _build_page():
                sessions = data_service.get_live_sessions(
                    live_id=live_id, status='ended', limit=200
                ) or []
                sessions.sort(key=lambda s: s.start_time or get_china_now(), reverse=True)

                items = []
                for s in sessions[offset:offset + 50]:
                    items.append({
                        'live_id': s.live_id,
                        'session_id': s.id,
                        'streamer_id': _resolve_anchor_id(data_service, s.live_id),
                        'streamer': s.anchor_name or '',
                        'title': (s.anchor_name or '') + ' 直播回放',
                        'cover': None,
                        'desc': None,
                        'type': 0,
                        'started_at': _iso(s.start_time),
                        'ended_at': _iso(s.end_time),
                        'delivery_succeeded': s.status == 'ended',
                        'delivery_failed': False,
                        'delivery_partial': False,
                        'delivery_cancelled': False,
                        'total_income': float(s.total_income or 0),
                        'peak_viewer_count': s.peak_viewer_count or 0,
                        'urls': [],
                        'ids': [],
                    })
                # 礼物采集开关：直播中实时数据入口文案需要（关闭且非首页账号时为 true）
                try:
                    from services.gift_collect import enabled as _gc_enabled, home_enabled as _gc_home_enabled
                    # 各房间按自己的开关：首页三账号看独立开关，其它房间看总开关
                    _off = (not _gc_home_enabled()) if live_id in HOME_STREAMER_IDS else (not _gc_enabled())
                    gc_off = bool(live_id) and _off
                except Exception:
                    gc_off = False
                return {'items': items, 'total': len(sessions), 'gc_off': gc_off}

            page = _history_cache.get_or_set((str(live_id or ''), offset), 15.0, _build_page)
            return ok({'list': page['items'], 'total': page['total'],
                       'has_more': (offset + 50) < page['total'], 'gift_collect_off': page['gc_off']})
        except Exception as e:
            logger.error(f"/api/history 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/live-report/session', methods=['GET'])
    def live_report_session():
        """单场战报。query: session_id 或 live_id（取该房间最近一场）。"""
        try:
            session_id = request.args.get('session_id') or request.args.get('sessionId')
            live_id = request.args.get('live_id') or request.args.get('liveId')

            if not session_id and not live_id:
                return fail(1, '缺少 session_id 或 live_id')

            db = data_service.get_session()
            try:
                q = db.query(LiveSession)
                if session_id:
                    try:
                        q = q.filter(LiveSession.id == int(session_id))
                    except (TypeError, ValueError):
                        return fail(1, 'session_id 格式错误')
                else:
                    q = q.filter(LiveSession.live_id == live_id)
                session_obj = q.order_by(LiveSession.start_time.desc()).first()
            finally:
                db.close()

            if not session_obj:
                return fail(1, '未找到直播场次')

            # 战报聚合走 5s TTL 缓存：同场次 5 秒内所有请求共享一次 DB 聚合。
            # 缓存值视为只读；下面 gift_collect_off/contrib_locked/ranking 都在浅拷贝上改，
            # 不会污染其他请求看到的数据。
            def _build_report():
                _room = data_service.get_live_room(session_obj.live_id)
                return build_session_report(data_service, session_obj, _room)

            _cache_key = int(session_obj.id)
            _cache_hit = _session_report_cache.get(_cache_key) is not None
            cached = _session_report_cache.get_or_set(_cache_key, 5.0, _build_report)
            report = dict(cached)
            # 礼物采集开关：关闭且非首页账号时，贡献榜空态提示改「后端采集账号异常」
            try:
                from services.gift_collect import enabled as _gc_enabled, home_enabled as _gc_home_enabled
                # 各房间按自己的开关：首页三账号看独立开关，其它房间看总开关
                report['gift_collect_off'] = (not _gc_home_enabled()) if session_obj.live_id in HOME_STREAMER_IDS else (not _gc_enabled())
            except Exception:
                report['gift_collect_off'] = False
            # 贡献榜广告解锁：锁定时不下发榜单数据（防抓包绕过），统计/排序逻辑零改动。
            # 闸门判定极便宜（两次 kv 查询），每次实时算，不受缓存窗口影响——
            # 刚解锁的用户下一次请求立刻能拿到榜单。
            try:
                locked = contrib_ad_locked(request.args.get('openid') or '',
                                           session_obj.live_id, session_obj.id)
            except Exception as e:
                logger.warning(f'contrib ad gate 异常: {e}')
                locked = False
            report['contrib_locked'] = bool(locked)
            if locked:
                report['ranking'] = []
            resp = ok(report)
            resp.headers['X-Report-Cache'] = 'HIT' if _cache_hit else 'MISS'
            return resp
        except Exception as e:
            logger.error(f"/api/mini-program/live-report/session 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/live-events', methods=['GET'])
    def mini_program_live_events():
        """开播/下播事件时间线（来自 live_sessions）。query: live_ids 逗号分隔, limit。"""
        try:
            live_ids_raw = (request.args.get('live_ids') or '').strip()
            ids = [x.strip() for x in live_ids_raw.split(',') if x.strip()]
            limit = max(1, min(int(request.args.get('limit', 50) or 50), 200))
            db = data_service.get_session()
            try:
                q = db.query(LiveSession)
                if ids:
                    q = q.filter(LiveSession.live_id.in_(ids))
                sessions = q.order_by(LiveSession.start_time.desc()).limit(80).all()
            finally:
                db.close()
            avatar_map = {}
            try:
                room_ids = list({s.live_id for s in sessions})
                if room_ids:
                    rooms_q = db.query(LiveRoom).filter(LiveRoom.live_id.in_(room_ids)).all()
                    avatar_map = {r.live_id: getattr(r, 'avatar_url', None) for r in rooms_q}
            except Exception:
                avatar_map = {}
            starts = [s.start_time for s in sessions if s.start_time]
            det_map = _detected_events_map(
                {s.live_id for s in sessions},
                (min(starts) - timedelta(minutes=10)) if starts else datetime.now() - timedelta(days=1),
                datetime.now())
            events = []
            for s in sessions:
                name = s.anchor_name or s.live_id
                if s.start_time:
                    hit = _nearest_detected(det_map.get(str(s.live_id)), s.start_time) or s.start_time
                    events.append({
                        'ts': hit.timestamp(),
                        'time': hit.strftime('%Y-%m-%d %H:%M:%S'),
                        'is_offline': False,
                        'streamer': name,
                        'avatar': avatar_map.get(s.live_id),
                        'live_id': s.live_id,
                        'session_id': s.id,
                    })
                if s.end_time and s.status == 'ended':
                    events.append({
                        'ts': s.end_time.timestamp(),
                        'time': s.end_time.strftime('%Y-%m-%d %H:%M:%S'),
                        'is_offline': True,
                        'streamer': name,
                        'avatar': avatar_map.get(s.live_id),
                        'live_id': s.live_id,
                        'session_id': s.id,
                    })
            events.sort(key=lambda x: x['ts'], reverse=True)
            return ok({'list': events[:limit], 'total': len(events[:limit])})
        except Exception as e:
            logger.error(f"/api/mini-program/live-events 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/img', methods=['GET'])
    def mini_program_img_proxy():
        """抖音图片代理：-sign 图床域名有 Referer 防盗链，小程序 <image> 直连 403。
        仅放行 douyinpic.com 域名，防止被当开放代理使用。"""
        from urllib.parse import urlparse
        import requests as _rq
        raw = request.args.get('u') or ''
        if not raw.startswith('https://'):
            return fail(1, '仅支持https图片')
        host = urlparse(raw).hostname or ''
        if not (host == 'douyinpic.com' or host.endswith('.douyinpic.com')
                or host == 'douyinstatic.com' or host.endswith('.douyinstatic.com')):
            return fail(1, '不支持的图片域名')
        try:
            r = _rq.get(raw, timeout=10, headers={
                'Referer': 'https://www.douyin.com/',
                'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                               '(KHTML, like Gecko) Chrome/120.0 Safari/537.36'),
            })
            if r.status_code != 200:
                return fail(1, f'上游{r.status_code}')
            resp = make_response(r.content)
            resp.headers['Content-Type'] = r.headers.get('Content-Type', 'image/jpeg')
            resp.headers['Cache-Control'] = 'public, max-age=3600'
            return resp
        except Exception as e:
            logger.warning(f"图片代理失败 {raw[:80]}: {e}")
            return fail(1, '图片加载失败')

    @bp.route('/mini-program/face-image', methods=['GET'])
    def mini_program_face_image():
        """人脸命中截图（data/face_hits/）。<image> 组件无法携带签名头，仅 key 校验。query: key, name。"""
        import re as _re
        from flask import send_file
        try:
            name = os.path.basename(request.args.get('name') or '')
            if not _re.match(r'^face_[A-Za-z0-9_.-]+\.jpg$', name):
                return fail(1, '参数错误')
            path = os.path.join(_DATA_DIR, 'face_hits', name)
            if not os.path.isfile(path):
                return fail(1, '图片不存在')
            resp = send_file(path, mimetype='image/jpeg')
            resp.headers['Cache-Control'] = 'public, max-age=86400'
            return resp
        except Exception as e:
            logger.error(f"/api/mini-program/face-image 失败: {e}")
            return fail(1, '图片加载失败')

    @bp.route('/mini-program/run-logs', methods=['GET'])
    def mini_program_run_logs():
        """运行日志（订阅消息推送记录）。query: type=live|mic|face|chat|gift, limit。"""
        try:
            etype = (request.args.get('type') or 'live').strip()
            limit = request.args.get('limit', 50)
            # 仅返回本人推送记录：按网关 token 反查 openid，杜绝跨用户信息泄露。
            # 反查不到（异常路径）用必不匹配的哨兵值，宁可空也不能回落到全体记录
            _tok = request.headers.get('X-Token') or ''
            _me = (_openid_by_token(_tok) or '') if _tok else ''
            from services.push_log import list_push_logs
            logs = list_push_logs(limit=200, etype=etype, openid=_me or '__no_match__') or []
            items = []
            # 各类型推送记录的卡片文案（此前不分类型一律写"开播提醒已推送"）
            type_desc = {
                'live': '开播提醒已推送', 'mic': '连麦提醒已推送',
                'face': '人脸提醒已推送', 'chat': '弹幕提醒已推送',
                'gift': '礼物提醒已推送',
                'task': '任务通知已发送',
            }
            for i, lg in enumerate(logs[:max(1, min(int(limit or 50), 200))]):
                import datetime
                dt = datetime.datetime.fromtimestamp(lg.get('ts') or 0)
                items.append({
                    'id': lg.get('ts'),
                    'ts': lg.get('ts'),
                    'time': dt.strftime('%Y-%m-%d %H:%M:%S'),
                    'streamer': lg.get('streamer') or '',
                    'desc': (lg.get('streamer') or '主播') + (' 测试推送已发送' if lg.get('source') == 'test' else ' ' + type_desc.get(etype, '提醒已推送')),
                    'detail': lg.get('detail') or '',
                    'success': bool(lg.get('success')),
                    'errmsg': lg.get('errmsg') or '',
                })
            return ok({'list': items, 'total': len(items)})
        except Exception as e:
            logger.error(f"/api/mini-program/run-logs 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/subscribe/toggle', methods=['POST'])
    def mini_program_subscribe_toggle():
        """增量开关某类提醒：{openid, type, enabled}。enabled=false 精确移除该类，不影响其它类型。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            t = (body.get('type') or '').strip()
            enabled = bool(body.get('enabled'))
            if not openid or t not in TEMPLATE_IDS:
                return fail(1, '参数错误')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            with _STORE_LOCK:
                rec = mp_mysql_store.user_get_one(openid) or {}
                cur = set(rec.get('types') or [])
                if enabled:
                    cur.add(t)
                else:
                    cur.discard(t)
                rec['types'] = sorted(cur)
                rec.setdefault('subscribed_ids', [])
                rec['updated_at'] = int(time.time())
                mp_mysql_store.user_upsert_one(openid, rec)
            return ok({'type': t, 'enabled': enabled, 'types': rec['types']})
        except Exception as e:
            logger.error(f"/api/mini-program/subscribe/toggle 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/subscribe/reset-quota', methods=['POST'])
    def mini_program_reset_quota():
        """清除通知缓存：重置该用户在服务器的推送配额（credit_count 清零），
        用于修复本地与服务器额度不一致导致的无法推送问题。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            if not openid:
                return fail(1, '缺少 openid')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            with _STORE_LOCK:
                rec = mp_mysql_store.user_get_one(openid)
                if rec is not None:
                    rec['credit_count'] = 0
                    rec['updated_at'] = int(time.time())
                    mp_mysql_store.user_upsert_one(openid, rec)
            return ok({'credit_count': 0, 'reset': True})
        except Exception as e:
            logger.error(f"/api/mini-program/subscribe/reset-quota 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/behavior-events', methods=['GET'])
    def mini_program_behavior_events():
        """行为监控事件（弹幕/礼物等），供运行日志展示。query: type, limit。"""
        try:
            etype = (request.args.get('type') or 'chat').strip()
            limit = request.args.get('limit', 50)
            from services.behavior_watch import list_events
            events = list_events(etype, limit)
            # 头像映射(11-10):房间图标=live_rooms.avatar_url(anchor_name/live_id双键);
            # 发送者头像=贡献表最新avatar(uid精确+昵称兜底),http转https。
            # 人脸tab目标固定陈泽→事件user=陈泽按uid命中其贡献表头像
            def _https(u):
                u = (u or '').strip()
                if u.startswith('http://'):
                    u = 'https://' + u[7:]
                return u

            def _base(nm):
                # 基础名:按 -/（/( 截断的前缀,吸收'陈泽-'vs'陈泽'、'黑白-（饱门）'等变体
                nm = (nm or '').strip()
                for sep in ('-', '\uff08', '('):
                    i = nm.find(sep)
                    if i > 1:
                        return nm[:i].strip()
                return nm
            # 发送者=主播本人,头像实时取房间表(主播头像会变,不写死不兜底);
            # 房间图标同源,基础名变体('陈泽-'vs'陈泽')兜底
            icon_map = {}
            try:
                db2 = data_service.get_session()
                try:
                    for r in db2.query(LiveRoom).all():
                        u = _https(getattr(r, 'avatar_url', None))
                        if not u:
                            continue
                        if getattr(r, 'anchor_name', None):
                            icon_map[r.anchor_name] = u
                            icon_map.setdefault(_base(r.anchor_name), u)
                        icon_map[str(r.live_id)] = u
                finally:
                    db2.close()
            except Exception:
                pass
            # 发送者按账号对应主播:名单名→uid→自家房间号→房间表实时头像(主播改名只改名单,头像不断)
            UID_HOME_ROOM = {"63871524957": "9896719.", "1183503735327748": "woaihualai666",
                             "3116463066710620": "76084627741"}
            name2uid = {}
            try:
                from services.behavior_watch import get_config
                for u in ((get_config() or {}).get("users") or []):
                    uid = str(u.get("id") or "")
                    if uid:
                        for nm in (u.get("custom_name"), u.get("name")):
                            if nm:
                                name2uid[str(nm)] = uid
            except Exception:
                pass
            import datetime as _dt
            items = []
            for e in events:
                dt = _dt.datetime.fromtimestamp(e.get('ts') or 0)
                items.append({
                    'id': e.get('ts'),
                    'ts': e.get('ts'),
                    'time': dt.strftime('%Y-%m-%d %H:%M:%S'),
                    'user': e.get('user') or '',
                    'room': e.get('room') or '',
                    'content': e.get('content') or '',
                    'success': bool(e.get('success', True)),
                    'kind': e.get('kind') or '',
                    'score': e.get('score'),
                    'image': e.get('image') or '',
                    'user_avatar': icon_map.get(UID_HOME_ROOM.get(name2uid.get(e.get('user') or '', ''), ''), '')
                        or icon_map.get(e.get('user') or '', '')
                        or icon_map.get(_base(e.get('user') or ''), ''),
                    'room_icon': icon_map.get(e.get('room') or '', '')
                        or icon_map.get(_base(e.get('room') or ''), ''),
                })
            return ok({'list': items, 'total': len(items)})
        except Exception as ex:
            logger.error(f"/api/mini-program/behavior-events 失败: {ex}")
            return fail(1, '运行日志获取失败，请稍后重试')

    @bp.route('/mini-program/feature-flags', methods=['GET'])
    def mini_program_feature_flags():
        """提醒类型全局功能开关（供小程序端禁用对应功能项）。"""
        try:
            return ok({'flags': get_feature_flags()})
        except Exception as e:
            logger.error("/api/mini-program/feature-flags 失败: %s" % e)
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/subscribe/streamer', methods=['POST'])
    def mini_program_subscribe_streamer():
        """传媒页每主播订阅开关：{openid, streamer_id, subscribed}。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            streamer_id = str(body.get('streamer_id') or '').strip()
            subscribed = bool(body.get('subscribed'))
            if not openid or not streamer_id:
                return fail(1, '缺少 openid 或 streamer_id')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            with _STORE_LOCK:
                rec = mp_mysql_store.user_get_one(openid) or {}
                ids = [str(x) for x in (rec.get('subscribed_ids') or [])]
                if subscribed and streamer_id not in ids:
                    ids.append(streamer_id)
                if not subscribed and streamer_id in ids:
                    ids = [x for x in ids if x != streamer_id]
                rec['subscribed_ids'] = ids
                rec.setdefault('types', [])
                rec['updated_at'] = int(time.time())
                mp_mysql_store.user_upsert_one(openid, rec)
            return ok({'streamer_id': streamer_id, 'subscribed': subscribed, 'subscribed_ids': ids})
        except Exception as e:
            logger.error(f"/api/mini-program/subscribe/streamer 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/tool/unlock-status', methods=['GET'])
    def mini_program_tool_unlock_status():
        """隐藏工具（灯牌查询）解锁状态：?openid= 。已验证过密码的用户免再输入。"""
        openid = (request.args.get('openid') or '').strip()
        if not openid:
            return fail(1, '缺少 openid')
        with _STORE_LOCK:
            rec = mp_mysql_store.user_get_one(openid) or {}
        return ok({'unlocked': bool(rec.get('tool_unlocked'))})

    @bp.route('/mini-program/tool/unlock', methods=['POST'])
    def mini_program_tool_unlock():
        """隐藏工具（灯牌查询）密码验证通过后记录：{openid, userToken}。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            if not openid:
                return fail(1, '缺少 openid')
            _t = _check_token(openid, body)
            if _t:
                return fail(1, _t)
            with _STORE_LOCK:
                rec = mp_mysql_store.user_get_one(openid) or {}
                rec['tool_unlocked'] = True
                rec['updated_at'] = int(time.time())
                mp_mysql_store.user_upsert_one(openid, rec)
            return ok({'unlocked': True})
        except Exception as e:
            logger.error(f"/api/mini-program/tool/unlock 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/fansclub/resolve', methods=['GET'])
    def fansclub_resolve():
        """[自用] 从主页分享链接/短链/sec_uid 中解析出 sec_uid。

        支持：完整 sec_uid 直接返回；含 /user/<sec_uid> 的链接；v.douyin.com 短链（302 展开）。"""
        key = (request.args.get('key') or '').strip()
        raw = (request.args.get('q') or '').strip()
        if not session.get('authenticated') and key != 'czfc-7k2m9x':
            return fail(1, '未登录')
        if not raw:
            return fail(1, '缺少参数 q')
        import re as _re
        # 直接就是 sec_uid
        if _re.match(r'^MS4wLjABAAAA[A-Za-z0-9_-]+$', raw):
            return ok({'sec_uid': raw})
        # 文本中提取 sec_uid
        m = _re.search(r'MS4wLjABAAAA[A-Za-z0-9_-]{20,}', raw)
        if m:
            return ok({'sec_uid': m.group(0)})
        # 抖音号（unique_id）→ sec_uid：iesdouyin v2 游客接口，免 Cookie 免签名
        if not raw.lower().startswith('http') and not raw.startswith('MS4wLjABAAAA'):
            try:
                import requests as _rq2
                ur = _rq2.get('https://www.iesdouyin.com/web/api/v2/user/info/',
                              params={'unique_id': raw},
                              headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'},
                              timeout=8)
                ui = ((ur.json() or {}).get('user_info') or {})
                sec_d = (ui.get('sec_uid') or '').strip()
                if sec_d:
                    return ok({'sec_uid': sec_d,
                               'nickname': ui.get('nickname') or '',
                               'unique_id': ui.get('unique_id') or raw})
            except Exception:
                pass
        # 短链展开
        import requests as _rq
        try:
            r = _rq.get(raw if raw.startswith('http') else 'https://' + raw,
                        headers={'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15'},
                        allow_redirects=False, timeout=8)
            loc = r.headers.get('Location', '') or ''
            m = _re.search(r'MS4wLjABAAAA[A-Za-z0-9_-]{20,}', loc)
            if m:
                return ok({'sec_uid': m.group(0)})
        except Exception:
            pass
        return fail(1, '无法解析，请粘贴含 sec_uid 的主页链接')

    # 灯牌查询逐笔日志（09-20）：resolve/check 每笔记录参数、状态、耗时、响应摘要
    @bp.before_request
    def _fc_log_start():
        if request.path.startswith('/api/fansclub/'):
            g._fc_t0 = time.time()

    @bp.after_request
    def _fc_log_resp(resp):
        try:
            t0 = g.get('_fc_t0')
            if t0 is not None:
                ms = int((time.time() - t0) * 1000)
                q = (request.args.get('q') or '')[:40]
                usec = (request.args.get('user_sec_uid') or '')[-12:]
                anchor = (request.args.get('anchor_sec_uid') or request.args.get('live_id') or '')[:24]
                snippet = ''
                try:
                    snippet = resp.get_data()[:160].decode('utf-8', errors='replace')
                except Exception:
                    pass
                logger.info(f'[灯牌查询] {request.path} q={q!r} user尾={usec} anchor={anchor} '
                            f'HTTP={resp.status_code} 耗时{ms}ms resp={snippet}')
        except Exception:
            pass
        return resp

    _ANCHOR_NICK_CACHE = {}

    # 灯牌查询上游保护（12-14）：抖音风控时返回空body或10011"当前服务繁忙"，
    # 此时进入 60s 全局冷却——冷却内直接回话不再打抖音，避免查询页反复刷新
    # 把风控越刷越久；成功结果按 (user,anchor) 缓存 60s 吸收重复点击。
    _FC_STATE = {'fail_until': 0.0, 'cache': {}}

    def _fc_load_cookie():
        """灯牌查询专用 Cookie（fansclub 文件优先，回退主 cookie）；全空返回 ''。

        注意新版 cookie 7000+ 字符,严禁 [:2000] 截断——sessionid 被切必被 10011 拒(实测定罪)。
        fansclub cookie 与主 cookie 完全隔离(2026-10-01),仅灯牌查询使用,不参与房间监控/采集。"""
        for _ck_name in ('douyin_cookie_fansclub.txt', 'douyin_cookie.txt'):
            try:
                _ck_path = os.path.join(os.path.dirname(os.path.dirname(
                    os.path.abspath(__file__))), 'data', _ck_name)
                with open(_ck_path, encoding='utf-8') as f:
                    cookie = f.read().strip()
                if cookie:
                    return cookie
            except Exception:
                continue
        return ''

    def _fc_resolve_anchor(anchor_sec, live_id):
        """主播参数解析：贴了 sec 直接用；只有 live_id 时从 anchor_info 缓存解析 sec。"""
        if anchor_sec or not live_id:
            return anchor_sec
        try:
            from services.anchor_info import _load_cache
            return ((_load_cache().get('secuid:' + str(live_id)) or {}) or {}).get('sec_uid') or ''
        except Exception:
            return ''

    def _fc_query_upstream(user_sec, anchor_sec, live_id):
        """灯牌查询上游（key 端点与小程序端点共用）。含风控冷却与 60s 结果缓存。

        成功返回 (payload, '')；失败返回 (None, errmsg)。"""
        cookie = _fc_load_cookie()
        if not cookie:
            return None, '维护中'
        _ckey = (user_sec, anchor_sec)
        _now = time.time()
        if _now < _FC_STATE['fail_until']:
            return None, '抖音接口繁忙，请1分钟后再试'
        _cached = _FC_STATE['cache'].get(_ckey)
        if _cached and _now - _cached[1] < 60:
            return _cached[0], ''
        try:
            r = requests.get(
                'https://live.douyin.com/webcast/user/profile/',
                params={'aid': '6383', 'device_platform': 'web',
                        'sec_target_uid': user_sec, 'sec_anchor_id': anchor_sec},
                headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                         'Referer': 'https://www.douyin.com/', 'Cookie': cookie},
                timeout=(3, 8))
            try:
                _j = r.json()
            except Exception:
                _FC_STATE['fail_until'] = _now + 60
                logger.warning(f'fansclub check 上游非JSON: HTTP {r.status_code} len={len(r.content)}')
                return None, '抖音接口繁忙，请稍后再试'
            if int(_j.get('status_code') or 0) != 0:
                _FC_STATE['fail_until'] = _now + 60
                logger.warning(f'fansclub check 上游拒绝: status_code={_j.get("status_code")} '
                               f'prompts={(((_j.get("data") or {}).get("prompts")) or "")[:60]}')
                return None, '抖音接口繁忙，请稍后再试'
            data = (_j.get('data') or {})
            ud = (data.get('user_data') or {})
            up = (data.get('user_profile') or {})
            bi = (up.get('base_info') or {})
            fc = (ud.get('fans_club') or {}).get('data') or {}
            anchor_total = ((up.get('fans_club') or {}).get('total_fans_count'))
            joined = int(fc.get('user_fans_club_status') or 0) > 0
            # 昵称（全空白字符昵称回落抖音号）
            nick = (ud.get('nickname') or bi.get('nickname') or '').strip()
            display_id = str(bi.get('display_id') or ud.get('display_id') or '')
            # 纯空白/隐形填充字符昵称（U+3164 等的 isspace() 为 False，strip 剥不掉）视为空
            _visible = [c for c in nick if not (c.isspace() or ord(c) in (
                0x3164, 0x2800, 0x200b, 0x200c, 0x200d, 0xfeff, 0x180e, 0x2060, 0x115f, 0x1160))]
            if not _visible:
                nick = display_id or '抖音用户'
            # 头像（720 优先，退 100）
            avatar = ''
            for _avk in ('avatar_medium', 'avatar_thumb'):
                _ul = ((ud.get(_avk) or {}).get('url_list') or [])
                if _ul:
                    avatar = _ul[0]
                    break
            # 荣誉等级（badge_image_list content 优先，退 pay_grade.level）
            honor_level = 0
            bl = ud.get('badge_image_list') or []
            if bl:
                honor_level = int((((bl[0] or {}).get('content') or {}).get('level')) or 0)
            if not honor_level:
                honor_level = int((ud.get('pay_grade') or {}).get('level') or 0)
            # 会员开通状态 + 状态图标（profile 卡片开放区 subscription 块返回当前状态对应图）
            is_member = bool((ud.get('subscribe') or {}).get('is_member')) or bool((up.get('subscribe_info') or {}).get('is_member'))
            member_icon = ''
            for _el in (((up.get('open_area') or {}).get('business_area_v3') or {}).get('top_element_list') or []):
                if (_el or {}).get('name') != 'subscription':
                    continue
                for _p in ((((_el or {}).get('honor_wall_content') or {}).get('honor_wall_bottom_display') or {}).get('pieces') or []):
                    _ul = ((((_p or {}).get('image_value') or {}).get('image') or {}).get('url_list') or [])
                    if _ul:
                        member_icon = _ul[0]
                        break
                if member_icon:
                    break
            # 主播昵称：webcast 官方接口不含，用 iesdouyin 游客接口取——
            # 有抖音号(live_id)走 unique_id 精确匹配；贴链接场景拿到的 sec 走 sec_uid 参数。缓存 1h。
            anchor_nickname = ''
            try:
                now_ts = time.time()
                ckey = str(live_id or anchor_sec)
                rec = _ANCHOR_NICK_CACHE.get(ckey)
                if not rec or now_ts - rec[1] > 3600:
                    _nick = ''
                    if live_id:
                        _p = {'unique_id': str(live_id)}
                    elif anchor_sec:
                        _p = {'sec_uid': str(anchor_sec)}
                    else:
                        _p = None
                    if _p:
                        _ir = requests.get(
                            'https://www.iesdouyin.com/web/api/v2/user/info/',
                            params=_p,
                            headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'},
                            timeout=(3, 8))
                        _nick = str((((_ir.json() or {}).get('user_info') or {}).get('nickname')) or '').strip()
                    rec = (_nick, now_ts)
                    _ANCHOR_NICK_CACHE[ckey] = rec
                anchor_nickname = rec[0]
            except Exception:
                anchor_nickname = ''
            payload = {
                'joined': joined,
                'fans_club_status': int(fc.get('user_fans_club_status') or 0),
                'anchor_nickname': anchor_nickname,
                'level': int(fc.get('level') or 0),
                'club_name': fc.get('club_name') or '',
                'anchor_fans_club_total': anchor_total,
                'nickname': nick,
                'display_id': display_id,
                'avatar': avatar,
                'honor_level': honor_level,
                'is_member': is_member,
                'member_icon': member_icon,
            }
            if len(_FC_STATE['cache']) > 200:
                _FC_STATE['cache'].clear()
            _FC_STATE['cache'][_ckey] = (payload, _now)
            return payload, ''
        except Exception as e:
            logger.warning(f'fansclub check 失败: {e}')
            return None, '查询失败'

    @bp.route('/fansclub/check', methods=['GET'])
    def fansclub_check():
        """[自用] 查指定观众在指定主播直播间的粉丝团灯牌状态（HTML 查询页/口令鉴权，不计数）。

        参数：user_sec_uid=观众sec_uid（必填）；
             anchor_sec_uid=主播sec_uid 或 live_id=直播间ID（二选一，自动解析）。
        需后台登录 session。Cookie 由服务端自动携带。"""
        key = (request.args.get('key') or '').strip()
        if not session.get('authenticated') and key != 'czfc-7k2m9x':
            return fail(1, '未登录')
        user_sec = (request.args.get('user_sec_uid') or '').strip()
        anchor_sec = (request.args.get('anchor_sec_uid') or '').strip()
        live_id = (request.args.get('live_id') or '').strip()
        anchor_sec = _fc_resolve_anchor(anchor_sec, live_id)
        if not user_sec or not anchor_sec:
            return fail(1, '缺少参数：user_sec_uid 与（anchor_sec_uid 或 live_id）')
        payload, err = _fc_query_upstream(user_sec, anchor_sec, live_id)
        if err:
            return fail(1, err)
        return ok(payload)

    # ---- 灯牌查询次数（2026-12-14：看激励视频发放，查询成功扣 1，免广告账号直查）----

    def _fc_ad_free(openid):
        """永久免广告判定：status=1 且 is_permanent_free_ad=1（与贡献榜判定口径一致）。"""
        try:
            rec = mp_mysql_store.ad_free_get(openid) or {}
            return bool(rec.get('status')) and bool(rec.get('is_permanent_free_ad'))
        except Exception:
            return False

    def _fc_ad_bonus():
        """一次广告发放的查询次数（后台可配，feature_flags fc_ad_bonus，缺省 1）。"""
        try:
            n = int(_load_flags().get('fc_ad_bonus', 1))
        except Exception:
            n = 1
        return max(1, min(n, 100))

    def _fc_ad_daily_limit():
        """每用户单日广告奖励上限（feature_flags fc_ad_daily_limit，缺省 10；<=0 不限）。"""
        try:
            n = int(_load_flags().get('fc_ad_daily_limit', 10))
        except Exception:
            n = 10
        return min(max(n, 0), 500)

    def _fc_free_daily():
        """每用户单日免费查询次数（feature_flags fc_free_daily，缺省 3；0=关闭）。"""
        try:
            n = int(_load_flags().get('fc_free_daily', 3))
        except Exception:
            n = 3
        return min(max(n, 0), 100)

    def _fc_quota_cap():
        """单用户查询次数余额上限（feature_flags fc_quota_cap，缺省 0=不上限）。"""
        try:
            n = int(_load_flags().get('fc_quota_cap', 0))
        except Exception:
            n = 0
        return min(max(n, 0), 9999)

    def _fc_quota_enabled():
        """灯牌查询计次总开关（feature_flags fc_quota_enabled，缺省开）。
        关=审核过渡期：所有用户免次数直查，不扣次不看广告。"""
        try:
            return bool(_load_flags().get('fc_quota_enabled', True))
        except Exception:
            return True

    @bp.route('/mini-program/fansclub/quota', methods=['GET'])
    def mp_fc_quota():
        """当前用户查询次数余额 + 免广告标记 + 单次广告发放数 + 计次开关状态。openid 由网关按 token 注入。"""
        try:
            openid = (request.args.get('openid') or '').strip()
            if not openid:
                return fail(1, '未登录')
            return ok({
                'count': mp_mysql_store.fc_quota_get(openid),
                'ad_free': _fc_ad_free(openid),
                'ad_left_today': mp_mysql_store.fc_ad_reward_left(openid, _fc_ad_daily_limit()),
                'free_left_today': mp_mysql_store.fc_free_left(openid, _fc_free_daily()),
                'bonus_per_ad': _fc_ad_bonus(),
                'enabled': _fc_quota_enabled(),
                'quota_cap': _fc_quota_cap(),
            })
        except Exception as e:
            logger.error(f'/api/mini-program/fansclub/quota 失败: {e}')
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/fansclub/ad-reward', methods=['POST'])
    def mp_fc_ad_reward():
        """完整观看激励视频后回传：发放 _fc_ad_bonus 次查询次数。openid 由网关按 token 定版。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            if not openid:
                return fail(1, '未登录')
            # 余额已达全局上限时不让看广告：先拦截，避免白看广告还占当日奖励名额
            cap = _fc_quota_cap()
            if cap > 0 and mp_mysql_store.fc_quota_get(openid) >= cap:
                logger.info(f'[灯牌查询] 广告发放拦截：余额已达上限 openid={openid[:6]}… cap={cap}')
                return fail(1, '已到次数上限，先消耗一些再来获取吧')
            gained = _fc_ad_bonus()
            granted, ad_left = mp_mysql_store.fc_ad_reward_try(openid, _fc_ad_daily_limit())
            if not granted:
                logger.info(f'[灯牌查询] 广告发放超单日上限 openid={openid[:6]}…')
                return fail(1, '今日广告奖励已达上限，明天再来看吧')
            count, gained_actual = mp_mysql_store.fc_quota_add(openid, gained, cap=_fc_quota_cap())
            logger.info(f'[灯牌查询] 广告发放 openid={openid[:6]}… +{gained_actual} 余额={count} 今日剩余奖励={ad_left}')
            return ok({'gained': gained_actual, 'count': count, 'ad_left_today': ad_left})
        except Exception as e:
            logger.error(f'/api/mini-program/fansclub/ad-reward 失败: {e}')
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/fansclub/check', methods=['POST'])
    def mp_fc_check():
        """小程序灯牌查询：免广告账号直查不计次；普通用户查询成功扣 1 次（失败/风控不扣）。

        参数：user_sec_uid +（anchor_sec_uid | live_id）。openid 由网关按 token 定版。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            if not openid:
                return fail(1, '未登录')
            user_sec = (body.get('user_sec_uid') or '').strip()
            anchor_sec = (body.get('anchor_sec_uid') or '').strip()
            live_id = (body.get('live_id') or '').strip()
            anchor_sec = _fc_resolve_anchor(anchor_sec, live_id)
            if not user_sec or not anchor_sec:
                return fail(1, '缺少参数：user_sec_uid 与（anchor_sec_uid 或 live_id）')
            ad_free = _fc_ad_free(openid) or not _fc_quota_enabled()
            free_limit = _fc_free_daily()
            use_free = False
            if not ad_free:
                if free_limit > 0 and mp_mysql_store.fc_free_left(openid, free_limit) > 0:
                    use_free = True          # 先用当日免费额度，不扣余额
                elif mp_mysql_store.fc_quota_get(openid) < 1:
                    return fail(1, '查询次数不足，看广告可获取次数')
            payload, err = _fc_query_upstream(user_sec, anchor_sec, live_id)
            if err:
                return fail(1, err)
            # 查询成功才占用额度（免费/扣次）；并发下恰好扣空时放行本次结果（对用户从宽）
            count = None
            free_left = None
            if not ad_free:
                if use_free:
                    if mp_mysql_store.fc_free_try(openid, free_limit):
                        free_left = mp_mysql_store.fc_free_left(openid, free_limit)
                        count = mp_mysql_store.fc_quota_get(openid)
                    else:
                        # 并发下免费额度被抢完，退回扣余额
                        left = mp_mysql_store.fc_quota_consume(openid)
                        count = left if left is not None else 0
                else:
                    left = mp_mysql_store.fc_quota_consume(openid)
                    count = left if left is not None else 0
                free_left = mp_mysql_store.fc_free_left(openid, free_limit)
            out = dict(payload)
            out['ad_free'] = ad_free
            out['count'] = count
            out['free_left_today'] = free_left
            return ok(out)
        except Exception as e:
            logger.error(f'/api/mini-program/fansclub/check 失败: {e}')
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/subscribe/state', methods=['GET'])
    def mini_program_subscribe_state():
        """跨设备设置同步：返回当前用户完整设置（types/dnd/范围/额度/昵称）。"""
        try:
            token = request.headers.get('X-Token') or ''
            if not token:
                _auth = request.headers.get('Authorization') or ''
                if _auth.startswith('Bearer '):
                    token = _auth[7:].strip()
            openid = _openid_by_token(token) if token else ''
            if not openid:
                return fail(1, '未登录')
            rec = mp_mysql_store.user_get_one(openid) or {}
            types = rec.get('types') or []
            return ok({
                'types': types,
                'only_home_streamers': bool(rec.get('only_home_streamers')),
                'dnd_mode': bool(rec.get('dnd_mode')),
                'dnd_start': rec.get('dnd_start') or '22:00',
                'dnd_end': rec.get('dnd_end') or '08:00',
                'credit_count': int(rec.get('credit_count') or 0),
                'nickname': rec.get('nickname') or '',
                'tool_unlocked': bool(rec.get('tool_unlocked')),
            })
        except Exception as e:
            logger.error(f'/api/mini-program/subscribe/state 失败: {e}')
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/subscribe/streamers', methods=['GET'])
    def mini_program_subscribe_streamers():
        """查询某用户订阅的主播列表。?openid="""
        openid = (request.args.get('openid') or '').strip()
        if not openid:
            return fail(1, '缺少 openid')
        rec = mp_mysql_store.user_get_one(openid) or {}
        return ok({'subscribed_ids': [str(x) for x in (rec.get('subscribed_ids') or [])]})

    @bp.route('/mini-program/home-order', methods=['GET'])
    def mini_program_home_order():
        """首页主播展示顺序（后台面板配置，小程序只读）。"""
        from api.rooms import _load_home_order
        return ok({'order': _load_home_order()})

    @bp.route('/mini-program/contrib-unlock', methods=['POST'])
    def contrib_unlock():
        """观看激励视频后回传解锁（需求1）。openid 由网关按 token 定版，幂等。"""
        try:
            body = request.get_json(silent=True) or {}
            openid = (body.get('openid') or '').strip()
            try:
                session_id = int(body.get('session_id') or 0)
            except (TypeError, ValueError):
                return fail(1, 'session_id 格式错误')
            if not openid or not session_id:
                return fail(1, '缺少 openid 或 session_id')

            db = data_service.get_session()
            try:
                sess = db.query(LiveSession).filter(LiveSession.id == session_id).first()
            finally:
                db.close()
            if not sess:
                return fail(1, '场次不存在')
            if sess.live_id not in AD_UNLOCK_ROOMS:
                return fail(1, '该场次无需解锁')
            if not ad_unlock_enabled():
                return ok({'unlocked': True, 'note': 'switch_off'})

            created = mp_mysql_store.ad_session_unlock_put(openid, session_id)
            return ok({'unlocked': True, 'created': bool(created)})
        except Exception as e:
            logger.error(f"/api/mini-program/contrib-unlock 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/live-report/contributor', methods=['GET'])
    def live_report_contributor():
        """贡献榜用户明细：送了什么礼物/数量/价值 + 最近弹幕。query: session_id, user_id"""
        try:
            session_id = request.args.get('session_id')
            user_id = (request.args.get('user_id') or '').strip()
            if not session_id or not user_id:
                return fail(1, '缺少 session_id 或 user_id')
            # 锁定场次禁止拉取贡献明细（与榜单同闸，防直接调接口绕过）
            _lk_db = data_service.get_session()
            try:
                _lk_sess = _lk_db.query(LiveSession).filter(LiveSession.id == int(session_id)).first()
            finally:
                _lk_db.close()
            if _lk_sess and contrib_ad_locked(request.args.get('openid') or '',
                                              _lk_sess.live_id, _lk_sess.id):
                return fail(1, '请先观看广告解锁本场贡献榜')
            db = data_service.get_session()
            try:
                gifts = (db.query(GiftMessage)
                         .filter(GiftMessage.live_session_id == int(session_id),
                                 GiftMessage.user_id == user_id)
                         .all())
                chats = (db.query(ChatMessage)
                         .filter(ChatMessage.live_session_id == int(session_id),
                                 ChatMessage.user_id == user_id)
                         .order_by(ChatMessage.created_at.desc())
                         .limit(20).all())
            finally:
                db.close()

            agg = {}
            order = []
            for g in gifts:
                key = g.gift_name or '未知礼物'
                if key not in agg:
                    agg[key] = {'gift_name': key, 'gift_count': 0, 'total_value': 0.0}
                    order.append(key)
                agg[key]['gift_count'] += int(g.gift_count or 0)
                agg[key]['total_value'] += float(g.total_value or 0)
            gift_list = sorted(agg.values(), key=lambda x: x['total_value'], reverse=True)

            nickname = gifts[0].user_name if gifts else (chats[0].user_name if chats else user_id)
            return ok({
                'user_id': user_id,
                'nickname': nickname,
                'gifts': gift_list,
                'gift_total_value': sum(x['total_value'] for x in gift_list),
                'chats': [
                    {'content': c.content, 'time': _iso(c.created_at), 'type': c.message_type or 'chat'}
                    for c in reversed(chats)
                ],
            })
        except Exception as e:
            logger.error(f"/api/mini-program/live-report/contributor 失败: {e}")
            return fail(1, '服务器开小差了，请稍后重试')

    @bp.route('/mini-program/live-report/pk-report', methods=['GET'])
    def pk_report():
        """PK 战报。DouyinLiveHub 未采集 PK，返回空列表。"""
        return ok({'battles': [], 'total': 0, 'list': []})

    return bp

