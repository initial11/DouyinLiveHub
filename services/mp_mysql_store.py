"""小程序侧存储的 MySQL 适配层（2026-09-11 由 JSON 文件迁移）。

覆盖原 5 个 JSON 存储，接口语义与原实现逐一对应：
- api/subscriptions.json   -> mp_users 表          users_all / users_save
- api/feature_flags.json   -> mp_kv 表             flags_all / flags_save
- data/behavior_watch.json -> mp_kv 表             behavior_config_all / behavior_config_save
- data/behavior_events.json-> mp_behavior_events 表 behavior_events_all / behavior_events_save
- data/push_logs.json      -> mp_push_logs 表      push_logs_all / push_logs_save

调用方（api/mini_program.py、services/push_log.py、services/behavior_watch.py）
只换底层读写；列表/字典语义（环形上限、按 ts 删除、整条重建、字段透传）保持不变。
原 JSON 文件保留在原地不再读写，作为迁移前备份；表数据随每日 mysqldump 自动备份。

users_save 的整条重建按"已知列 + extra 兜底列"拆分：未知字段自动落 extra 并在
读取时原样带回，从存储层杜绝"新增字段被整条重建抹掉"一类事故（user_token /
tool_unlocked 两次事故的根治）。
"""
import time

from sqlalchemy import create_engine, func as sa_func, text as sa_text
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError

import config
from models.database import (
    Base, MpUser, MpKv, MpBehaviorEvent, MpPushLog,
    MpAdSessionUnlock, MpAdFreeUser, MpFcQuota, LiveSession, get_china_now,
)

_ENGINE = None
_TABLES = (
    MpUser.__table__, MpKv.__table__, MpBehaviorEvent.__table__, MpPushLog.__table__,
    MpAdSessionUnlock.__table__, MpAdFreeUser.__table__, MpFcQuota.__table__,
)

# mp_users 已知列 -> 读取缺省值（与原 JSON 时代各调用方 .get() 的隐含默认一致）
_USER_FIELDS = {
    'user_token': '',
    'nickname': '',
    'types': [],
    'credit_count': 0,
    'subscribed_ids': [],
    'only_home_streamers': False,
    'dnd_mode': False,
    'dnd_start': '22:00',
    'dnd_end': '08:00',
    'tool_unlocked': False,
    'updated_at': 0,
}


def _engine():
    global _ENGINE
    if _ENGINE is None:
        _ENGINE = create_engine(config.DATABASE_URL, pool_pre_ping=True, pool_recycle=1800)
        # 只建本模块的表，不碰监控数据表（create_all 幂等）
        Base.metadata.create_all(bind=_ENGINE, tables=list(_TABLES))
        # 老表补列（2026-12-14 广告奖励单日上限），幂等：列已存在时忽略报错
        for _ddl in (
            "ALTER TABLE mp_fc_quota ADD COLUMN ad_reward_date VARCHAR(10) NULL COMMENT '当日广告奖励计数日期'",
            "ALTER TABLE mp_fc_quota ADD COLUMN ad_reward_count INT NOT NULL DEFAULT 0 COMMENT '当日已领取广告奖励次数'",
            "ALTER TABLE mp_fc_quota ADD COLUMN free_date VARCHAR(10) NULL COMMENT '当日免费查询计数日期'",
            "ALTER TABLE mp_fc_quota ADD COLUMN free_used_count INT NOT NULL DEFAULT 0 COMMENT '当日已用免费查询次数'",
        ):
            try:
                with _ENGINE.begin() as _c:
                    _c.execute(sa_text(_ddl))
            except Exception:
                pass
    return _ENGINE


# ---- 订阅用户（原 subscriptions.json，dict[openid, rec]）----

_USERS_CACHE = {'data': None, 'ts': 0.0}
_USERS_CACHE_TTL = 60.0  # 2026-12-10: 登录风暴全表 JSON 解码打满 CPU，加进程内 60s 缓存


def _user_rec_from_row(r):
    """MpUser 行 -> rec dict（users_all / user_get_one 共用映射）。"""
    rec = {
        'user_token': r.user_token or '',
        'nickname': r.nickname or '',
        'types': list(r.types or []),
        'credit_count': int(r.credit_count or 0),
        'subscribed_ids': list(r.subscribed_ids or []),
        'only_home_streamers': bool(r.only_home_streamers),
        'dnd_mode': bool(r.dnd_mode),
        'dnd_start': r.dnd_start or '22:00',
        'dnd_end': r.dnd_end or '08:00',
        'tool_unlocked': bool(r.tool_unlocked),
        'updated_at': int(r.updated_at or 0),
    }
    # extra 兜底：未知字段原样带回（含未来新增字段）
    for k, v in (r.extra or {}).items():
        rec[k] = v
    return rec


def users_all():
    import time as _t
    now = _t.time()
    c = _USERS_CACHE
    if c['data'] is not None and now - c['ts'] < _USERS_CACHE_TTL:
        return c['data']
    with Session(_engine()) as s:
        rows = s.query(MpUser).all()
        out = {}
        for r in rows:
            out[r.openid] = _user_rec_from_row(r)
        _USERS_CACHE['data'] = out
        _USERS_CACHE['ts'] = now
        return out


def _apply_user_rec(row, rec):
    """rec 字段写入 ORM 行（known 走列、其余进 extra）；缺省字段保留行现值。"""
    rec = dict(rec or {})
    known = {}
    extra = {}
    for k, v in rec.items():
        if k in _USER_FIELDS:
            known[k] = v
        else:
            extra[k] = v
    row.user_token = str(known.get('user_token') or row.user_token or '')
    row.nickname = str(known.get('nickname') or row.nickname or '')
    if 'types' in known:
        row.types = list(known['types'] or [])
    elif row.types is None:
        row.types = []
    cc = known.get('credit_count')
    row.credit_count = int(cc if cc is not None else row.credit_count or 0)
    # 2026-12-14 修复「最后一个订阅主播取消不了」：原先写法
    # `list(known.get('subscribed_ids') or row.subscribed_ids or [])` 把空列表 [] 当成
    # "未传"而回落旧值——用户把最后一个传媒主播取消后新值正是 []，落库仍保留旧列表。
    # types 同理（关闭最后一类提醒也清不掉）。改为按 key 是否出现判断：
    # rec 带了该 key 就以它为准（含空列表），没带才保留行现值（兼容增量写调用方）。
    if 'subscribed_ids' in known:
        row.subscribed_ids = list(known['subscribed_ids'] or [])
    elif row.subscribed_ids is None:
        row.subscribed_ids = []
    row.only_home_streamers = bool(known.get('only_home_streamers', row.only_home_streamers))
    row.dnd_mode = bool(known.get('dnd_mode', row.dnd_mode))
    row.dnd_start = str(known.get('dnd_start') or row.dnd_start or '22:00')
    row.dnd_end = str(known.get('dnd_end') or row.dnd_end or '08:00')
    row.tool_unlocked = bool(known.get('tool_unlocked', row.tool_unlocked))
    ua = known.get('updated_at')
    row.updated_at = int(ua if ua is not None else row.updated_at or 0)
    row.extra = extra


def live_session_current_id(live_id):
    """查直播间当前直播中场次的 id（无则 None）。
    2026-12-12 供推送页参数携带 session_id 用——通知卡片锁定具体场次，
    避免 live_id 口径加载'最新场次'导致的串场(用户报告)。"""
    with Session(_engine()) as s:
        r = (s.query(LiveSession.id)
             .filter(LiveSession.live_id == str(live_id),
                     LiveSession.status == 'live')
             .order_by(LiveSession.id.desc())
             .first())
        return r[0] if r else None


def user_get_openid_by_token(token):
    """鉴权门专用（2026-12-12）：token -> openid 单行索引查询 O(1)。
    替代 _openid_by_token 的全表重建——登录风暴下全表加载把 api 打死(554)。"""
    with Session(_engine()) as s:
        r = s.query(MpUser.openid).filter(MpUser.user_token == str(token)).first()
        return r[0] if r else None


def user_get_one(openid):
    """单行读取（2026-12-10 热路径专用）：O(1)，替代 _load_store 全表加载。"""
    with Session(_engine()) as s:
        r = s.query(MpUser).filter(MpUser.openid == str(openid)).first()
        return _user_rec_from_row(r) if r else None


def user_delete_one(openid):
    """单行删除（2026-12-10）：管理面板删除用户专用（users_save 已 upsert-only）。"""
    with Session(_engine()) as s:
        n = s.query(MpUser).filter(MpUser.openid == str(openid)).delete()
        s.commit()
    _USERS_CACHE['data'] = None
    _USERS_CACHE['ts'] = 0.0
    return n > 0


def user_upsert_one(openid, rec):
    """单行 upsert（rec 为完整 rec——由 user_get_one 取出后合并改动而来）。"""
    attempt = 0
    while True:
        try:
            with Session(_engine()) as s:
                row = s.query(MpUser).filter(MpUser.openid == str(openid)).first()
                if row is None:
                    row = MpUser(openid=str(openid))
                    s.add(row)
                _apply_user_rec(row, rec)
                s.commit()
            break
        except IntegrityError:
            attempt += 1
            if attempt >= 3:
                raise
            time.sleep(0.05)
    _USERS_CACHE['data'] = None
    _USERS_CACHE['ts'] = 0.0


def users_save(store):
    """整条重建语义（upsert-only，2026-12-10 起不再删除库里多出的用户）。"""
    store = dict(store or {})
    with Session(_engine()) as s:
        existing = {r.openid: r for r in s.query(MpUser).all()}
        for openid, rec in store.items():
            row = existing.pop(openid, None)
            if row is None:
                row = MpUser(openid=str(openid))
                s.add(row)
            _apply_user_rec(row, rec)
        # 2026-12-10: 双容器部署后禁用整条重建的删除语义——
        # 旧视图全量保存会误删另一容器新增的用户，改为纯 upsert。
        s.commit()
        _USERS_CACHE['data'] = None  # 落库后失效缓存，下次加载取最新
        _USERS_CACHE['ts'] = 0.0


def user_upsert_login(openid: str, user_token: str, nickname=None):
    """登录热路径专用（2026-12-10）：单行 get-or-create + 更新。

    背景：get_openid 是最高频接口，旧实现走 load-all(2487行JSON解码) +
    save-all(2487对象ORM flush) 在登录风暴下把 gevent 循环冻死(504)。
    单行操作 O(1)，与全量语义的差别仅是不删除其他用户——登录路径本就无删除需求。

    并发（2026-12-11）：同用户双并发登录会同时 SELECT 到空 → 双 INSERT 撞主键
    （删除账号后的重登潮实测触发）。撞键自动回退重试：此时行已存在，走更新路径。
    """
    attempt = 0
    while True:
        try:
            with Session(_engine()) as s:
                row = s.query(MpUser).filter(MpUser.openid == str(openid)).first()
                if row is None:
                    row = MpUser(openid=str(openid))
                    s.add(row)
                if user_token is not None:
                    row.user_token = str(user_token)
                if nickname is not None:
                    row.nickname = str(nickname)
                row.updated_at = int(time.time())
                s.commit()
            break
        except IntegrityError:
            attempt += 1
            if attempt >= 3:
                raise
            time.sleep(0.05)
    # 2026-12-12 关键修复：登录不再失效 users_all 缓存——
    # 登录风暴下每次登录都清缓存，导致鉴权门每请求全表重载(1826行ORM)=554 死亡螺旋。
    # 登录只改 token/昵称，推送扇出/计数不依赖其新鲜度，交给 60s TTL 自然刷新。
    # （缓存不主动失效，60s TTL 自然刷新——见上注释）




# ---- 推送日志单行操作(O(1),替代整表重建) ----
def push_log_append(entry, max_keep=None):
    """插入一条;按主键 id 尾部保留 max_keep 条(常态删0行,PK索引)。"""
    entry = dict(entry or {})
    with Session(_engine()) as s:
        s.add(MpPushLog(
            ts=int(entry.get('ts') or 0),
            etype=str(entry.get('etype') or '')[:20],
            openid=str(entry.get('openid') or '')[:64],
            success=bool(entry.get('success')),
            payload=entry,
        ))
        s.commit()
        if max_keep:
            mx = s.query(sa_func.max(MpPushLog.id)).scalar()
            if mx and mx > max_keep:
                s.query(MpPushLog).filter(MpPushLog.id <= mx - max_keep).delete()
                s.commit()


def push_logs_list(limit=100, openid=None, etype=None, success=None):
    """SQL 过滤 + id 倒序 limit,新在前。"""
    with Session(_engine()) as s:
        q = s.query(MpPushLog)
        if openid:
            q = q.filter(MpPushLog.openid == openid)
        if etype:
            q = q.filter(MpPushLog.etype == etype)
        if success is not None:
            q = q.filter(MpPushLog.success == bool(success))
        rows = q.order_by(MpPushLog.id.desc()).limit(int(limit)).all()
        return [dict(r.payload or {}) for r in rows]


def push_logs_clear(etype=None):
    with Session(_engine()) as s:
        q = s.query(MpPushLog)
        if etype:
            n = q.filter(MpPushLog.etype == etype).delete()
        else:
            n = q.delete()
        s.commit()
        return n


def push_logs_remove_ts(ts):
    with Session(_engine()) as s:
        n = s.query(MpPushLog).filter(MpPushLog.ts == int(ts)).delete()
        s.commit()
        return 1 if n else 0


def push_logs_stats():
    with Session(_engine()) as s:
        total = s.query(sa_func.count(MpPushLog.id)).scalar() or 0
        ok = s.query(sa_func.count(MpPushLog.id)).filter(MpPushLog.success.is_(True)).scalar() or 0
        last = s.query(sa_func.max(MpPushLog.ts)).scalar() or 0
    return {'total': total, 'success': ok, 'fail': total - ok, 'last_ts': last}


# ---- 用户额度单行原子操作(O(1),替代全表读写) ----
def user_credit_get(openid):
    with Session(_engine()) as s:
        r = s.query(MpUser.credit_count).filter(MpUser.openid == str(openid)).first()
        return int(r[0]) if r and r[0] is not None else 0


def user_credit_decrement(openid, n=1, min_val=0):
    """原子 UPDATE:credit=GREATEST(credit-n,min)。返回受影响行数。"""
    ts = int(time.time())
    with Session(_engine()) as s:
        newv = sa_func.greatest(sa_func.coalesce(MpUser.credit_count, 0) - int(n), int(min_val))
        r = s.query(MpUser).filter(MpUser.openid == str(openid)).update(
            {MpUser.credit_count: newv, MpUser.updated_at: ts}, synchronize_session=False)
        s.commit()
        return r


def user_credit_set(openid, val):
    ts = int(time.time())
    with Session(_engine()) as s:
        r = s.query(MpUser).filter(MpUser.openid == str(openid)).update(
            {MpUser.credit_count: int(val), MpUser.updated_at: ts}, synchronize_session=False)
        s.commit()
        return r


def users_credits_decrement_many(openids, n=1, min_val=0):
    """批量原子扣减(单会话多语句),返回处理数。"""
    oid_list = [str(o) for o in openids if o]
    if not oid_list:
        return 0
    ts = int(time.time())
    with Session(_engine()) as s:
        newv = sa_func.greatest(sa_func.coalesce(MpUser.credit_count, 0) - int(n), int(min_val))
        r = s.query(MpUser).filter(MpUser.openid.in_(oid_list)).update(
            {MpUser.credit_count: newv, MpUser.updated_at: ts}, synchronize_session=False)
        s.commit()
        return r

# ---- KV 配置（feature_flags / behavior_watch 配置，整块读写）----

def _kv_get(s, key):
    row = s.query(MpKv).filter(MpKv.k == key).first()
    if row is None or not isinstance(row.v, dict):
        return {}
    return dict(row.v)


def _kv_put(s, key, value):
    row = s.query(MpKv).filter(MpKv.k == key).first()
    if row is None:
        row = MpKv(k=key)
        s.add(row)
    row.v = dict(value or {})
    row.updated_at = int(time.time())


def flags_all():
    with Session(_engine()) as s:
        return _kv_get(s, 'feature_flags')


def flags_save(flags):
    with Session(_engine()) as s:
        _kv_put(s, 'feature_flags', flags)
        s.commit()


def behavior_config_all():
    with Session(_engine()) as s:
        return _kv_get(s, 'behavior_config')


def behavior_config_save(cfg):
    with Session(_engine()) as s:
        _kv_put(s, 'behavior_config', cfg)
        s.commit()


# ---- 行为事件（原 behavior_events.json，list[dict]，旧->新）----

def behavior_events_all():
    with Session(_engine()) as s:
        rows = (s.query(MpBehaviorEvent)
                .order_by(MpBehaviorEvent.ts.asc(), MpBehaviorEvent.id.asc())
                .all())
        return [dict(r.payload or {}) for r in rows]


def behavior_events_save(events):
    """整表重建语义（与原 JSON 整文件重写一致），由调用方负责环形裁剪。"""
    with Session(_engine()) as s:
        s.query(MpBehaviorEvent).delete()
        for e in list(events or []):
            e = dict(e or {})
            s.add(MpBehaviorEvent(
                ts=int(e.get('ts') or 0),
                etype=str(e.get('etype') or '')[:20],
                success=bool(e.get('success')),
                payload=e,
            ))
        s.commit()


# ---- 推送日志（原 push_logs.json，list[dict]，旧->新）----

def push_logs_all():
    with Session(_engine()) as s:
        rows = (s.query(MpPushLog)
                .order_by(MpPushLog.ts.asc(), MpPushLog.id.asc())
                .all())
        return [dict(r.payload or {}) for r in rows]


def push_logs_save(logs):
    """整表重建语义（与原 JSON 整文件重写一致），由调用方负责环形裁剪。"""
    with Session(_engine()) as s:
        s.query(MpPushLog).delete()
        for x in list(logs or []):
            x = dict(x or {})
            s.add(MpPushLog(
                ts=int(x.get('ts') or 0),
                etype=str(x.get('etype') or '')[:20],
                openid=str(x.get('openid') or '')[:64],
                success=bool(x.get('success')),
                payload=x,
            ))
        s.commit()


# ---- 贡献榜广告解锁（2026-11-28 需求1/3：场次解锁标记 + 永久免广告）----

def ad_session_unlock_get(user_id, session_id):
    """查 (openid, 场次) 解锁行；已解锁返回 True，未解锁/无行返回 False。"""
    with Session(_engine()) as s:
        row = (s.query(MpAdSessionUnlock)
               .filter(MpAdSessionUnlock.user_id == str(user_id),
                       MpAdSessionUnlock.live_session_id == int(session_id),
                       MpAdSessionUnlock.is_unlock.is_(True))
               .first())
        return row is not None


def ad_session_unlock_put(user_id, session_id):
    """幂等写入解锁标记（唯一键 openid×场次）。返回 True=本次新解锁，False=此前已解锁。"""
    with Session(_engine()) as s:
        row = (s.query(MpAdSessionUnlock)
               .filter(MpAdSessionUnlock.user_id == str(user_id),
                       MpAdSessionUnlock.live_session_id == int(session_id))
               .first())
        if row is None:
            s.add(MpAdSessionUnlock(
                user_id=str(user_id),
                live_session_id=int(session_id),
                is_unlock=True,
                unlock_time=get_china_now(),
            ))
            s.commit()
            return True
        if not row.is_unlock:
            row.is_unlock = True
            row.unlock_time = get_china_now()
            s.commit()
            return True
        return False


def _ad_free_row_dict(row):
    return {
        'user_id': row.user_id,
        'is_permanent_free_ad': bool(row.is_permanent_free_ad),
        'create_time': row.create_time.strftime('%Y-%m-%d %H:%M:%S') if row.create_time else '',
        'status': bool(row.status),
    }


def ad_free_get(user_id):
    """查永久免广告行；返回 dict 或 None。"""
    with Session(_engine()) as s:
        row = (s.query(MpAdFreeUser)
               .filter(MpAdFreeUser.user_id == str(user_id))
               .first())
        return _ad_free_row_dict(row) if row is not None else None


def ad_free_upsert(user_id, enabled):
    """授予/启用(enabled=True)或停用(enabled=False)永久免广告；统一按 openid 落库。
    停用只置 status=0 保留授予记录；判定链认 status=1 且 is_permanent_free_ad=1。"""
    with Session(_engine()) as s:
        row = (s.query(MpAdFreeUser)
               .filter(MpAdFreeUser.user_id == str(user_id))
               .first())
        if row is None:
            row = MpAdFreeUser(user_id=str(user_id), create_time=get_china_now())
            s.add(row)
        if enabled:
            row.is_permanent_free_ad = True
        row.status = bool(enabled)
        s.commit()
        return _ad_free_row_dict(row)


def ad_unlock_count_today():
    """今日场次解锁次数（mp_ad_session_unlocks 当天 unlock_time 计数，2026-12-13 面板需求）"""
    from datetime import datetime
    with Session(_engine()) as s:
        today0 = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        return s.query(sa_func.count(MpAdSessionUnlock.id)).filter(
            MpAdSessionUnlock.is_unlock == True,  # noqa: E712
            MpAdSessionUnlock.unlock_time >= today0,
        ).scalar() or 0


def ad_free_list():
    """全部永久免广告记录（含停用的，面板展示用），新授予在前。"""
    with Session(_engine()) as s:
        rows = s.query(MpAdFreeUser).order_by(MpAdFreeUser.id.desc()).all()
        return [_ad_free_row_dict(r) for r in rows]


# ---- 灯牌查询次数（2026-12-14：看激励视频发放，查询成功扣 1，免广告账号直查）----

def fc_quota_get(user_id):
    """查用户剩余灯牌查询次数；无行返回 0。"""
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id))
               .first())
        return int(row.quota or 0) if row is not None else 0


def fc_quota_add(user_id, n, cap=0):
    """发放 n 次查询次数（无行则建行）。cap>0 时余额封顶（超出部分不发放）。

    返回 (发放后余额, 实际发放数)。"""
    n = max(0, int(n))
    cap = max(0, int(cap or 0))
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id))
               .with_for_update()
               .first())
        if row is None:
            row = MpFcQuota(user_id=str(user_id), quota=0,
                            updated_at=get_china_now())
            s.add(row)
        old = int(row.quota or 0)
        new_quota = old + n
        if cap > 0 and new_quota > cap:
            new_quota = cap
        row.quota = new_quota
        row.updated_at = get_china_now()
        s.commit()
        return (int(row.quota), int(row.quota) - old)


def fc_quota_consume(user_id):
    """原子扣减 1 次（quota>=1 才扣）。返回剩余次数；次数不足返回 None。"""
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id),
                       MpFcQuota.quota >= 1)
               .with_for_update()
               .first())
        if row is None:
            return None
        row.quota = int(row.quota) - 1
        row.updated_at = get_china_now()
        s.commit()
        return int(row.quota)


def _fc_daily_key():
    """当日日期（北京时区），用于广告奖励计数滚动。"""
    return get_china_now().strftime('%Y-%m-%d')


def fc_ad_reward_try(user_id, daily_limit):
    """单日广告奖励计数 +1 并判断是否超限（行锁原子操作，日期按北京时区滚动）。

    成功返回 (True, 今日剩余可领次数)；已达上限返回 (False, 0)。
    daily_limit <= 0 视为不限制。"""
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id))
               .with_for_update()
               .first())
        if row is None:
            row = MpFcQuota(user_id=str(user_id), quota=0,
                            ad_reward_date=_fc_daily_key(), ad_reward_count=0,
                            updated_at=get_china_now())
            s.add(row)
        today = _fc_daily_key()
        if (row.ad_reward_date or '') != today:
            row.ad_reward_date = today
            row.ad_reward_count = 0
        if daily_limit and daily_limit > 0 and int(row.ad_reward_count or 0) >= daily_limit:
            s.commit()
            return (False, 0)
        row.ad_reward_count = int(row.ad_reward_count or 0) + 1
        row.updated_at = get_china_now()
        s.commit()
        left = -1 if (not daily_limit or daily_limit <= 0) else max(0, daily_limit - int(row.ad_reward_count))
        return (True, left)


def fc_ad_reward_left(user_id, daily_limit):
    """今日还剩多少次广告奖励可领；daily_limit <=0 表示不限，返回 -1。"""
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id))
               .first())
        if row is None or (row.ad_reward_date or '') != _fc_daily_key():
            return -1 if (not daily_limit or daily_limit <= 0) else (daily_limit or -1)
        used = int(row.ad_reward_count or 0)
        if not daily_limit or daily_limit <= 0:
            return -1
        return max(0, daily_limit - used)


def fc_free_left(user_id, daily_free):
    """今日还剩几次免费查询；无行/跨天视为未用满，返回 daily_free。"""
    if not daily_free or daily_free <= 0:
        return 0
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id))
               .first())
        used = 0
        if row is not None and (row.free_date or '') == _fc_daily_key():
            used = int(row.free_used_count or 0)
        return max(0, daily_free - used)


def fc_free_try(user_id, daily_free):
    """占用一次当日免费查询（行锁原子）。成功 True，额度耗尽 False。"""
    if not daily_free or daily_free <= 0:
        return False
    with Session(_engine()) as s:
        row = (s.query(MpFcQuota)
               .filter(MpFcQuota.user_id == str(user_id))
               .with_for_update()
               .first())
        if row is None:
            row = MpFcQuota(user_id=str(user_id), quota=0,
                            free_date=_fc_daily_key(), free_used_count=0,
                            updated_at=get_china_now())
            s.add(row)
        today = _fc_daily_key()
        if (row.free_date or '') != today:
            row.free_date = today
            row.free_used_count = 0
        if int(row.free_used_count or 0) >= daily_free:
            s.commit()
            return False
        row.free_used_count = int(row.free_used_count or 0) + 1
        row.updated_at = get_china_now()
        s.commit()
        return True
