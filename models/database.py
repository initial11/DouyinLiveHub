"""
数据库模型
使用SQLAlchemy ORM定义所有数据表结构
"""
from datetime import datetime, timezone, timedelta
from sqlalchemy import (
    Column, Integer, BigInteger, String, DateTime, Boolean, Float, Text,
    ForeignKey, Index, UniqueConstraint, JSON as SQLAlchemyJSON
)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship

# 定义东八区时间
CHINA_TZ = timezone(timedelta(hours=8))

def get_china_now():
    """获取当前东八区时间"""
    return datetime.now(CHINA_TZ)

Base = declarative_base()


class LiveRoom(Base):
    """直播间表"""
    __tablename__ = 'live_rooms'

    live_id = Column(String(50), primary_key=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=False, comment='主播名称')
    anchor_id = Column(String(50), nullable=True, comment='主播ID')
    avatar_url = Column(String(500), nullable=True, comment='主播头像URL')
    hidden = Column(Boolean, nullable=False, default=False, comment='是否隐藏：不在首页/小程序展示，仅管理面板可见')
    watch_config = Column(SQLAlchemyJSON, nullable=True, comment='房间级监控开关 {chat,face,mic,gift}:null/缺键=开')
    status = Column(String(20), nullable=False, default='stopped', comment='监控状态: monitoring/stopped/offline/error/archived')
    monitor_type = Column(String(10), nullable=False, default='manual', comment='监控类型: 24h/manual')
    auto_reconnect = Column(Boolean, nullable=False, default=False, comment='是否自动重连')
    reconnect_count = Column(Integer, nullable=False, default=0, comment='重连次数')
    last_connect_time = Column(DateTime, nullable=True, comment='最后连接时间')
    last_disconnect_time = Column(DateTime, nullable=True, comment='最后断开时间')
    error_message = Column(Text, nullable=True, comment='错误信息')
    archived_at = Column(DateTime, nullable=True, index=True, comment='归档时间，为空表示显示在主页')
    created_at = Column(DateTime, nullable=False, default=get_china_now, comment='创建时间')
    updated_at = Column(DateTime, nullable=False, default=get_china_now, onupdate=get_china_now, comment='更新时间')

    # 关系
    chat_messages = relationship('ChatMessage', back_populates='live_room', cascade='all, delete-orphan')
    gift_messages = relationship('GiftMessage', back_populates='live_room', cascade='all, delete-orphan')
    room_stats = relationship('RoomStats', back_populates='live_room', cascade='all, delete-orphan')
    user_contributions = relationship('UserContribution', back_populates='live_room', cascade='all, delete-orphan')
    system_events = relationship('SystemEvent', back_populates='live_room', cascade='all, delete-orphan')

    def __repr__(self):
        return f'<LiveRoom(live_id={self.live_id}, anchor_name={self.anchor_name}, status={self.status})>'


class ChatMessage(Base):
    """弹幕记录表"""
    __tablename__ = 'chat_messages'

    id = Column(Integer, primary_key=True, autoincrement=True)
    live_id = Column(String(50), ForeignKey('live_rooms.live_id', ondelete='CASCADE'), nullable=False, index=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=True, comment='主播名称')
    live_session_id = Column(Integer, ForeignKey('live_sessions.id', ondelete='SET NULL'), nullable=True, index=True, comment='直播场次ID')
    user_id = Column(String(50), nullable=False, index=True, comment='用户ID')
    user_name = Column(String(100), nullable=False, comment='用户名称')
    user_level = Column(Integer, nullable=True, comment='用户等级')
    content = Column(Text, nullable=False, comment='弹幕内容')
    is_gift_user = Column(Boolean, nullable=False, default=False, comment='是否是送礼用户')
    message_type = Column(String(20), nullable=False, default='chat', comment='消息类型: chat=普通弹幕 screen=飘屏 privilege=特权飘屏')
    fans_club_level = Column(Integer, nullable=True, default=0, comment='粉丝团等级')
    created_at = Column(DateTime, nullable=False, default=get_china_now, index=True, comment='创建时间')

    # 关系
    live_room = relationship('LiveRoom', back_populates='chat_messages')

    # 索引
    __table_args__ = (
        Index('idx_chat_room_time', 'live_id', 'created_at'),
    )

    def __repr__(self):
        return f'<ChatMessage(user={self.user_name}, content={self.content[:20]})>'


class GiftMessage(Base):
    """礼物记录表"""
    __tablename__ = 'gift_messages'

    id = Column(Integer, primary_key=True, autoincrement=True)
    live_id = Column(String(50), ForeignKey('live_rooms.live_id', ondelete='CASCADE'), nullable=False, index=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=True, comment='主播名称')
    live_session_id = Column(Integer, ForeignKey('live_sessions.id', ondelete='SET NULL'), nullable=True, index=True, comment='直播场次ID')
    user_id = Column(String(50), nullable=False, index=True, comment='用户ID')
    user_name = Column(String(100), nullable=False, comment='用户名称')
    user_level = Column(Integer, nullable=True, comment='用户等级')
    gift_id = Column(String(50), nullable=True, comment='礼物ID')
    gift_name = Column(String(100), nullable=False, comment='礼物名称')
    gift_count = Column(Integer, nullable=False, comment='礼物数量')
    gift_price = Column(Float, nullable=False, comment='礼物单价(钻石)')
    total_value = Column(Float, nullable=False, comment='总价值(钻石)')
    send_type = Column(String(10), nullable=False, default='normal', comment='发送类型: normal/combo')
    group_id = Column(String(50), nullable=True, comment='连击组ID')
    trace_id = Column(String(100), nullable=True, unique=True, comment='消息追踪ID，用于去重')
    fans_club_level = Column(Integer, nullable=True, default=0, comment='粉丝团等级')
    created_at = Column(DateTime, nullable=False, default=get_china_now, index=True, comment='创建时间')

    # 关系
    live_room = relationship('LiveRoom', back_populates='gift_messages')

    # 索引
    __table_args__ = (
        Index('idx_gift_room_time', 'live_id', 'created_at'),
        Index('idx_gift_user', 'user_id', 'created_at'),
    )

    def __repr__(self):
        return f'<GiftMessage(user={self.user_name}, gift={self.gift_name}x{self.gift_count})>'


class RoomStats(Base):
    """统计快照表"""
    __tablename__ = 'room_stats'

    id = Column(Integer, primary_key=True, autoincrement=True)
    live_id = Column(String(50), ForeignKey('live_rooms.live_id', ondelete='CASCADE'), nullable=False, index=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=True, comment='主播名称')
    current_user_count = Column(Integer, nullable=True, comment='当前观看人数')
    total_user_count = Column(Integer, nullable=True, comment='累计观看人数')
    total_like_count = Column(Integer, nullable=False, default=0, comment='累计点赞数')
    total_income = Column(Float, nullable=False, default=0, comment='总收入(钻石)')
    contributor_count = Column(Integer, nullable=False, default=0, comment='贡献者数量')
    stats_at = Column(DateTime, nullable=False, default=get_china_now, index=True, comment='统计时间')

    # 关系
    live_room = relationship('LiveRoom', back_populates='room_stats')

    # 索引
    __table_args__ = (
        Index('idx_stats_room_time', 'live_id', 'stats_at'),
    )

    def __repr__(self):
        return f'<RoomStats(live_id={self.live_id}, income={self.total_income})>'


class UserContribution(Base):
    """用户贡献榜"""
    __tablename__ = 'user_contributions'

    id = Column(Integer, primary_key=True, autoincrement=True)
    live_id = Column(String(50), ForeignKey('live_rooms.live_id', ondelete='CASCADE'), nullable=False, index=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=True, comment='主播名称')
    user_id = Column(String(50), nullable=False, index=True, comment='用户ID')
    user_name = Column(String(100), nullable=False, comment='用户名称')
    total_score = Column(Float, nullable=False, default=0, comment='总贡献值(钻石)')
    gift_count = Column(Integer, nullable=False, default=0, comment='送礼次数')
    chat_count = Column(Integer, nullable=False, default=0, comment='弹幕次数')
    like_count = Column(Integer, nullable=False, default=0, comment='点赞次数')
    user_avatar = Column(String(500), nullable=True, comment='用户头像URL')
    user_level = Column(Integer, nullable=True, default=0, comment='用户等级')
    gender = Column(Integer, nullable=True, comment='性别: 0未知 1男 2女')
    follower_count = Column(Integer, nullable=True, comment='粉丝数')
    following_count = Column(Integer, nullable=True, comment='关注数')
    age_range = Column(Integer, nullable=True, comment='年龄段')
    fans_club_level = Column(Integer, nullable=True, default=0, comment='粉丝团等级')
    honor_icon = Column(String(300), nullable=True, comment='官方荣誉等级图标URL(含转生形态)')
    user_sec_uid = Column(String(100), nullable=True, comment='用户sec_uid')
    created_at = Column(DateTime, nullable=False, default=get_china_now, comment='首次贡献时间')
    updated_at = Column(DateTime, nullable=False, default=get_china_now, onupdate=get_china_now, comment='更新时间')

    # 关系
    live_room = relationship('LiveRoom', back_populates='user_contributions')

    # 唯一约束
    __table_args__ = (
        UniqueConstraint('live_id', 'user_id', name='uq_room_user'),
        Index('idx_contribution_score', 'live_id', 'total_score'),
    )

    def __repr__(self):
        return f'<UserContribution(user={self.user_name}, score={self.total_score})>'


class SystemEvent(Base):
    """系统事件日志"""
    __tablename__ = 'system_events'

    id = Column(Integer, primary_key=True, autoincrement=True)
    live_id = Column(String(50), ForeignKey('live_rooms.live_id', ondelete='CASCADE'), nullable=True, index=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=True, comment='主播名称')
    event_type = Column(String(50), nullable=False, index=True, comment='事件类型: connect/disconnect/error/reconnect')
    event_message = Column(Text, nullable=True, comment='事件消息')
    event_data = Column(SQLAlchemyJSON, nullable=True, comment='事件数据(JSON)')
    created_at = Column(DateTime, nullable=False, default=get_china_now, index=True, comment='创建时间')

    # 关系
    live_room = relationship('LiveRoom', back_populates='system_events')

    # 索引
    __table_args__ = (
        Index('idx_event_room_time', 'live_id', 'created_at'),
        Index('idx_event_type_time', 'event_type', 'created_at'),
    )

    def __repr__(self):
        return f'<SystemEvent(type={self.event_type}, message={self.event_message})>'


class LiveSession(Base):
    """直播场次表 - 记录每场直播的开始和结束"""
    __tablename__ = 'live_sessions'

    id = Column(Integer, primary_key=True, autoincrement=True)
    live_id = Column(String(50), ForeignKey('live_rooms.live_id', ondelete='CASCADE'), nullable=False, index=True, comment='直播间ID')
    anchor_name = Column(String(100), nullable=True, comment='主播名称')
    start_time = Column(DateTime, nullable=False, default=get_china_now, comment='开播时间')
    end_time = Column(DateTime, nullable=True, comment='结束时间')
    status = Column(String(20), nullable=False, default='live', comment='状态: live/ended')
    total_income = Column(Float, nullable=False, default=0, comment='总收入(钻石)')
    total_gift_count = Column(Integer, nullable=False, default=0, comment='礼物总数')
    total_chat_count = Column(Integer, nullable=False, default=0, comment='弹幕总数')
    total_like_count = Column(Integer, nullable=False, default=0, comment='点赞总数')
    peak_viewer_count = Column(Integer, nullable=True, comment='峰值观看人数')
    follower_count_start = Column(Integer, nullable=True, comment='开播时主播粉丝数')
    follower_count_end = Column(Integer, nullable=True, comment='下播时主播粉丝数')
    fansclub_start = Column(Integer, nullable=True, comment='开播时粉丝团总人数')
    fansclub_end = Column(Integer, nullable=True, comment='下播时粉丝团总人数')
    created_at = Column(DateTime, nullable=False, default=get_china_now, comment='创建时间')
    updated_at = Column(DateTime, nullable=False, default=get_china_now, onupdate=get_china_now, comment='更新时间')

    # 关系
    live_room = relationship('LiveRoom')
    # gift_messages 和 chat_messages 的关系在各自模型中通过 backref 定义

    # 索引
    __table_args__ = (
        Index('idx_session_room_time', 'live_id', 'start_time'),
        Index('idx_session_status', 'status', 'start_time'),
    )

    def __repr__(self):
        return f'<LiveSession(live_id={self.live_id}, status={self.status}, income={self.total_income})>'


# ---- 小程序侧存储（2026-09-11 由 JSON 文件迁移，读写见 services/mp_mysql_store.py）----
# 原文件：api/subscriptions.json / api/feature_flags.json /
#         data/behavior_watch.json / data/behavior_events.json / data/push_logs.json

class MpUser(Base):
    """小程序订阅用户（原 api/subscriptions.json）"""
    __tablename__ = 'mp_users'
    __table_args__ = (
        Index('idx_mp_users_user_token', 'user_token'),
        {'mysql_charset': 'utf8mb4'},
    )

    openid = Column(String(64), primary_key=True, comment='微信openid')
    user_token = Column(String(80), default='', comment='身份校验token(ut_前缀)')
    nickname = Column(String(191), default='', comment='昵称')
    types = Column(SQLAlchemyJSON, comment='推送提醒类型列表(live/mic/chat/gift/work)')
    credit_count = Column(Integer, default=0, comment='剩余推送额度')
    subscribed_ids = Column(SQLAlchemyJSON, comment='订阅的非首页主播live_id列表')
    only_home_streamers = Column(Boolean, default=False, comment='仅推送陈泽主账号')
    dnd_mode = Column(Boolean, default=False, comment='免打扰开关')
    dnd_start = Column(String(8), default='22:00', comment='免打扰开始')
    dnd_end = Column(String(8), default='08:00', comment='免打扰结束')
    tool_unlocked = Column(Boolean, default=False, comment='隐藏工具解锁标记')
    updated_at = Column(Integer, default=0, comment='更新时间(epoch秒)')
    extra = Column(SQLAlchemyJSON, comment='兜底列：存放未知新增字段，防整条重建抹掉')


class MpKv(Base):
    """小型配置 KV（功能开关/行为监控配置，原 feature_flags.json、behavior_watch.json）"""
    __tablename__ = 'mp_kv'
    __table_args__ = {'mysql_charset': 'utf8mb4'}

    k = Column(String(64), primary_key=True)
    v = Column(SQLAlchemyJSON, comment='配置内容(JSON)')
    updated_at = Column(Integer, default=0, comment='更新时间(epoch秒)')


class MpBehaviorEvent(Base):
    """行为监控事件（原 data/behavior_events.json，环形200条由调用方裁剪）"""
    __tablename__ = 'mp_behavior_events'
    __table_args__ = {'mysql_charset': 'utf8mb4'}

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    ts = Column(Integer, index=True, comment='事件时间(epoch秒)')
    etype = Column(String(20), index=True, comment='chat/mic/gift')
    success = Column(Boolean, default=False, comment='是否已推送微信')
    payload = Column(SQLAlchemyJSON, comment='原始事件全字段(user/room/content/kind等)')


class MpPushLog(Base):
    """订阅消息推送日志（原 data/push_logs.json，环形2000条由调用方裁剪）"""
    __tablename__ = 'mp_push_logs'
    __table_args__ = {'mysql_charset': 'utf8mb4'}

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    ts = Column(Integer, index=True, comment='推送时间(epoch秒)')
    etype = Column(String(20), index=True, comment='live/mic/chat/gift/work')
    openid = Column(String(64), index=True, comment='目标用户')
    success = Column(Boolean, default=False, comment='发送是否成功')
    payload = Column(SQLAlchemyJSON, comment='原始日志全字段(template_id/page/streamer/detail/work_*)')


class MpAdSessionUnlock(Base):
    """贡献榜广告解锁标记（观看激励视频按直播场次解锁，2026-11-28）"""
    __tablename__ = 'mp_ad_session_unlocks'
    __table_args__ = (
        UniqueConstraint('user_id', 'live_session_id', name='uq_user_session'),
        {'mysql_charset': 'utf8mb4'},
    )

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    user_id = Column(String(64), nullable=False, comment='用户openid')
    live_session_id = Column(BigInteger, nullable=False, index=True, comment='直播场次ID(live_sessions.id)')
    is_unlock = Column(Boolean, default=False, comment='是否已解锁(isUnLock)')
    unlock_time = Column(DateTime, nullable=True, comment='解锁时间(unlockTime)')


class MpAdFreeUser(Base):
    """永久免广告用户（后台配置，判定优先级最高，2026-11-28）"""
    __tablename__ = 'mp_ad_free_users'
    __table_args__ = (
        UniqueConstraint('user_id', name='uq_ad_free_user'),
        {'mysql_charset': 'utf8mb4'},
    )

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    user_id = Column(String(64), nullable=False, comment='用户openid')
    is_permanent_free_ad = Column(Boolean, default=False, comment='是否授予永久免广告(isPermanentFreeAd)')
    create_time = Column(DateTime, nullable=True, comment='创建时间(createTime)')
    status = Column(Boolean, default=True, comment='是否启用(1启用/0停用)')


class MpFcQuota(Base):
    """灯牌查询次数余额（看激励视频发放，查询成功扣 1，2026-12-14）。
    免广告账号（mp_ad_free_users 启用中）不经过本表判定。"""
    __tablename__ = 'mp_fc_quota'
    __table_args__ = (
        UniqueConstraint('user_id', name='uq_fc_quota_user'),
        {'mysql_charset': 'utf8mb4'},
    )

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    user_id = Column(String(64), nullable=False, comment='用户openid')
    quota = Column(Integer, nullable=False, default=0, comment='剩余查询次数')
    updated_at = Column(DateTime, nullable=True, comment='最近变动时间')
    ad_reward_date = Column(String(10), nullable=True, comment='当日广告奖励计数所属日期(YYYY-MM-DD,北京时区)')
    ad_reward_count = Column(Integer, nullable=False, default=0, comment='当日已领取广告奖励次数')
    free_date = Column(String(10), nullable=True, comment='当日免费查询计数所属日期(YYYY-MM-DD,北京时区)')
    free_used_count = Column(Integer, nullable=False, default=0, comment='当日已用免费查询次数')
