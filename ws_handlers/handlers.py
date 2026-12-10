"""
WebSocket处理器
扩展核心抓取类，添加数据库存储和Socket.IO推送
"""
import gzip
import json
import os
import re
import threading
import time
from collections import deque
from typing import TYPE_CHECKING

import websocket

if TYPE_CHECKING:
    from services.room_manager import MonitoredRoom

from protobuf.douyin import PushFrame, Response, ChatMessage, GiftMessage, LikeMessage, RoomUserSeqMessage, ControlMessage, ScreenChatMessage, PrivilegeScreenChatMessage, User, RoomStatsMessage

# 飘屏弹幕存档（醒目留言/特权弹幕，独立于普通弹幕统计）
_SCREEN_CHAT_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'data', 'screen_chats.json')
_SCREEN_CHAT_LOCK = threading.Lock()
from utils.logger import get_logger
from crawler.fetcher import _load_room_id_cache
from services.gift_collect import enabled as gift_collect_enabled
from services.gift_collect import home_enabled as gift_collect_home_enabled
import config


def _honor_of(user):
    """官方当前荣誉等级图标 URL（转生用户平台自动下发新形态；无则 None）。"""
    try:
        urls = user.pay_grade.new_im_icon_with_level.url_list_list or []
        return urls[0] or None
    except Exception:
        return None


def _sec_of(user):
    try:
        return (getattr(user, 'sec_uid', '') or '').strip() or None
    except Exception:
        return None


def parse_formatted_number(value):
    """
    解析抖音返回的格式化数字（如 '46.8万', '1.2亿'）转换为整数
    """
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return int(value)

    value_str = str(value).strip()
    if not value_str:
        return 0

    # 处理带"万"的数字
    if '万' in value_str:
        num_str = value_str.replace('万', '').strip()
        try:
            return int(float(num_str) * 10000)
        except ValueError:
            return 0

    # 处理带"亿"的数字
    if '亿' in value_str:
        num_str = value_str.replace('亿', '').strip()
        try:
            return int(float(num_str) * 100000000)
        except ValueError:
            return 0

    # 直接解析数字
    try:
        return int(value_str)
    except ValueError:
        return 0


class WebDouyinLiveFetcher:
    """
    扩展核心抓取类，添加数据库存储和Socket.IO推送
    保持与原有WebDouyinLiveFetcher的兼容性
    """

    def __init__(self, live_id: str, data_service, socketio_instance, monitored_room: 'MonitoredRoom',
                 proxy_enabled=None, proxy_url=None):
        """
        初始化
        :param live_id: 直播间ID（作为唯一标识）
        :param data_service: 数据服务实例
        :param socketio_instance: Socket.IO实例
        :param monitored_room: MonitoredRoom实例
        :param proxy_enabled: 是否启用代理（None则从配置文件读取）
        :param proxy_url: 代理URL（None则从配置文件读取）
        """
        from crawler import DouyinLiveWebFetcher

        self.live_id = live_id
        self.data_service = data_service
        self.monitored_room = monitored_room
        self.socketio = socketio_instance

        # 代理配置
        self.proxy_enabled = proxy_enabled if proxy_enabled is not None else config.PROXY_ENABLED
        self.proxy_url = proxy_url if proxy_url is not None else config.get_proxy_url()

        # 初始化房间级日志器
        self.log = get_logger("handlers", live_id)

        # 创建核心抓取器实例，传递代理配置
        self._fetcher = DouyinLiveWebFetcher(live_id, proxy_enabled=self.proxy_enabled, proxy_url=self.proxy_url)

        # 设置回调函数
        self._fetcher._wsOnMessage = self._wsOnMessage
        self._fetcher._wsOnOpen = self._wsOnOpen
        self._fetcher._wsOnError = self._wsOnError
        self._fetcher._wsOnClose = self._wsOnClose

        # 本地数据（用于实时推送）
        self.traceId_list = []
        self.like_message_keys = []
        self.gift_users = set()
        self.total_income = 0
        self.current_session_id = None  # 当前直播场次ID
        self.current_viewer_count = 0  # 当前观看人数（用于计算峰值）
        self.max_viewer_count = 0  # 峰值观看人数
        self.anchor_name = None  # 主播名称
        # 连麦/未知 WS 消息观测的频控表（method -> 上次记录时间戳）
        self._link_obs_last = {}
        self._unknown_obs_last = {}
        # 连麦在麦检测：被监控用户 uid 活跃集 + PK 状态时间戳
        self._linkmic_active = set()
        self._linkmic_miss = {}
        self._linkmic_pending_leave = {}
        self._linkmic_seen_ts = {}
        self._pk_seen_at = 0.0

        # Cookie 被动测活信号（内存时间戳，不入库）
        self.ws_open_time = None    # WebSocket 连接建立时间
        self.last_chat_time = None  # 最近一条弹幕时间
        self.last_gift_time = None  # 最近一条礼物时间

        # 备连接热切换（2026-12-10）：主连接被抖音网关踢时零断档接管
        self._standby = None                    # 备连接内层 fetcher（缓冲模式）
        self._standby_enabled = False           # room_manager 按房间开启
        self._raw_buffer = deque(maxlen=2000)   # (recv_ts, 原始帧) 环形缓冲
        self._death_ts = None                   # 主连接死亡时刻（回放起点）
        self._promoted = False                  # 备连接是否已转正
        self._active_is_promoted = False        # 当前活跃连接为转正备连接
        self._promoted_ws = None                # 转正连接的 WebSocketApp 引用
        self._promoted_event = threading.Event()
        self._promoted_closed = threading.Event()

        self.log.info(f"初始化WebDouyinLiveFetcher: live_id={live_id}")

        # 尝试预加载当前场次数据（在所有实例变量初始化后）
        self._preload_session_data()

    def _preload_session_data(self):
        """预加载当前场次数据"""
        try:
            data_service = self.monitored_room.manager.data_service
            current_session = data_service.get_current_live_session(self.live_id)

            if current_session:
                self.current_session_id = current_session.id
                self.anchor_name = current_session.anchor_name
                self.log.info(f"预加载现有直播场次: session_id={self.current_session_id}")

                # 加载贡献榜
                if not self.monitored_room.user_contributions:
                    session_contributors = data_service.get_session_contributors(self.live_id, current_session.id, limit=1000)
                    for contributor in session_contributors:
                        self.monitored_room.user_contributions[contributor['user_id']] = {
                            'user_name': contributor['nickname'],
                            'score': contributor['contribution_value'],
                            'avatar': contributor['user_avatar'],
                            'gift_count': contributor['gift_count'],
                            'like_count': contributor.get('like_count', 0),
                            'user_level': contributor.get('user_level', 0),
                            'fans_club_level': contributor.get('fans_club_level', 0)
                        }
                    self.log.info(f"预加载了 {len(session_contributors)} 个贡献者到本地缓存")
        except Exception as e:
            self.log.error(f"预加载数据失败: {e}")

    def start(self):
        """启动WebSocket连接"""
        self._fetcher.start()

    def stop(self):
        """停止WebSocket连接（含备连接）"""
        self._fetcher.stop()
        self.stop_standby()

    def update_douyin_cookie(self, douyin_cookie: str, reconnect: bool = False):
        """更新 Cookie，并可断开当前 WebSocket 触发重连。"""
        self._fetcher.update_douyin_cookie(douyin_cookie)
        if reconnect and hasattr(self._fetcher, 'ws'):
            try:
                self._fetcher.ws.close()
            except Exception as e:
                self.log.debug(f"更新 Cookie 后断开 WebSocket 失败（已忽略）: {e}")

    # ---- 备连接热切换（2026-12-10）----
    # 主连接被抖音网关踢时零断档接管：备连接以"缓冲模式"常驻（只 ack/心跳/
    # 原始帧环形缓冲，不处理业务），主连接死亡瞬间由备连接线程回放死亡时刻
    # 之后的缓冲帧并转正为业务连接。回放起点精确到主连接 on_close 入口，
    # 死亡前的帧主连接已处理过，天然无重复，无需去重。

    def set_standby_enabled(self, enabled: bool):
        """room_manager 按房间开关备连接。"""
        self._standby_enabled = bool(enabled)
        if enabled:
            self._ensure_standby()

    def standby_promoted(self) -> bool:
        return self._promoted

    def wait_promoted(self, timeout: float = 15) -> bool:
        """主连接死亡后等待备连接转正完成。未启用/超时返回 False（走常规重连）。"""
        if not self._standby_enabled:
            return False
        return self._promoted_event.wait(timeout)

    def wait_promoted_closed(self, timeout: float = 14400) -> bool:
        """等待转正连接关闭（True=已关闭）。"""
        return self._promoted_closed.wait(timeout)

    def stop_standby(self):
        """关闭并清空备连接（wrapper 重建前调用，防连接泄漏）。"""
        sb = self._standby
        self._standby = None
        if sb is not None:
            try:
                sb.stop()
            except Exception:
                pass

    def _ensure_standby(self):
        """创建备连接。已存在时不重复创建。"""
        if self._standby is not None:
            return
        try:
            from crawler import DouyinLiveWebFetcher as _InnerFetcher
            sb = _InnerFetcher(self.live_id, proxy_enabled=self.proxy_enabled,
                               proxy_url=self.proxy_url)
            sb._wsOnOpen = self._standbyOnOpen
            sb._wsOnMessage = self._standbyOnMessage
            sb._wsOnError = self._standbyOnError
            sb._wsOnClose = self._standbyOnClose
            sb._promote_after = None
            self._standby = sb
            self._standby_thread = threading.Thread(
                target=sb.start, daemon=True, name=f"ws-standby-{self.live_id}")
            self._standby_thread.start()
        except Exception as e:
            self.log.warning(f"备连接启动失败: {e}")
            self._standby = None

    def _standbyOnOpen(self, ws):
        """备连接建立：只启动心跳保活，不做任何业务副作用。"""
        try:
            self._standby.record_websocket_open()
        except Exception:
            pass
        threading.Thread(target=self._standby._sendHeartbeat, daemon=True).start()
        self.log.info("备连接已建立（缓冲模式）")

    def _standbyOnError(self, ws, error):
        self.log.debug(f"备连接错误: {error}")

    def _standbyOnClose(self, ws, *args):
        if self._active_is_promoted and ws is self._promoted_ws:
            # 转正连接关闭：通知监控线程进入常规重连流程
            self._promoted_closed.set()
            self.log.warning("转正连接已关闭")
            return
        # 缓冲模式备连接提前死亡（主连接还活着）：3 秒后重建
        if self._standby_enabled and not self.monitored_room.shutdown_event.is_set():
            self.log.warning("备连接断开，3 秒后重建")
            self._standby = None
            threading.Thread(target=self._delayed_ensure_standby,
                             daemon=True, name=f"ws-standby-rebuild-{self.live_id}").start()

    def _delayed_ensure_standby(self):
        time.sleep(3)
        self._ensure_standby()

    def _standbyOnMessage(self, ws, message):
        """备连接消息入口：转正前只 ack+缓冲；收到转正请求后在备线程内
        回放死亡后的缓冲帧并切全量处理。run_forever 同步调用本方法，
        回放期间新帧排队在 socket 缓冲，无并发竞争。"""
        death_ts = getattr(self._standby, '_promote_after', None)
        if death_ts is not None:
            buf = list(self._raw_buffer)
            self._raw_buffer.clear()
            replayed = 0
            for ts, frame in buf:
                if ts >= death_ts:
                    try:
                        self._wsOnMessage(ws, frame, skip_ack=True)
                        replayed += 1
                    except Exception as e:
                        self.log.warning(f"备连接回放单帧失败: {e}")
            self._standby._promote_after = None
            self._promoted = True
            self._active_is_promoted = True
            self._promoted_ws = ws
            self._promoted_event.set()
            self.log.info(f"备连接已转正（回放 {replayed} 帧），接管业务")
            self._ensure_standby()  # 立即补位一条新备连接
        if self._promoted:
            self._wsOnMessage(ws, message)
            return
        # 缓冲模式：ack 保活 + 原始帧入环形缓冲（不解析业务，防重复计数）
        try:
            package = PushFrame().parse(message)
            response = Response().parse(gzip.decompress(package.payload))
            if response.need_ack:
                ack = PushFrame(log_id=package.log_id, payload_type='ack',
                                payload=response.internal_ext.encode('utf-8')).SerializeToString()
                ws.send(ack, websocket.ABNF.OPCODE_BINARY)
        except Exception:
            pass
        self._raw_buffer.append((time.time(), message))

    def get_room_status(self):
        """获取房间状态"""
        return self._fetcher.get_room_status()

    @property
    def status_error_message(self):
        return getattr(self._fetcher, "status_error_message", None)


    def _wsOnMessage(self, ws, message, skip_ack=False):
        """处理WebSocket消息（重写原有方法）"""
        try:
            self._fetcher.record_websocket_data()
            package = PushFrame().parse(message)
            response = Response().parse(gzip.decompress(package.payload))

            # 发送ACK确认
            if response.need_ack and not skip_ack:
                ack = PushFrame(
                    log_id=package.log_id,
                    payload_type='ack',
                    payload=response.internal_ext.encode('utf-8')
                ).SerializeToString()
                ws.send(ack, websocket.ABNF.OPCODE_BINARY)

            # 处理消息列表
            if response.messages_list:
                for msg in response.messages_list:
                    method = msg.method
                    self._fetcher.record_websocket_method(method)
                    try:
                        if method == 'WebcastChatMessage':
                            self._handle_chat_message(ChatMessage().parse(msg.payload))
                        elif method == 'WebcastGiftMessage':
                            self._handle_gift_message(GiftMessage().parse(msg.payload))
                        elif method == 'WebcastLikeMessage':
                            self._handle_like_message(LikeMessage().parse(msg.payload))
                        elif method == 'WebcastRoomUserSeqMessage':
                            self._handle_stats_message(RoomUserSeqMessage().parse(msg.payload))
                        elif method == 'WebcastControlMessage':
                            self._handle_control_message(ControlMessage().parse(msg.payload))
                        elif method == 'WebcastScreenChatMessage':
                            try:
                                self._handle_screen_chat(ScreenChatMessage().parse(msg.payload), '飘屏弹幕')
                            except Exception as e:
                                self._dump_screen_payload('ScreenChat', msg.payload, e)
                        elif method == 'WebcastPrivilegeScreenChatMessage':
                            try:
                                self._handle_screen_chat(PrivilegeScreenChatMessage().parse(msg.payload), '特权飘屏')
                            except Exception as e:
                                self._dump_screen_payload('PrivilegeScreen', msg.payload, e)
                        elif method == 'WebcastRoomStatsMessage':
                            self._handle_room_stats(RoomStatsMessage().parse(msg.payload))
                        elif method == 'WebcastFansclubMessage':
                            # 连麦检测载体之一（在麦粉丝团成员名单快照）：
                            # 方法名不含 link，必须显式路由，否则掉进未知采样器连麦检测失效
                            self._handle_link_message(method, msg.payload)
                        elif 'link' in method.lower():
                            # 连麦检测改走 WS 消息流：enter linker_map 已被抖音
                            # 降级清空（2026-09-08 实测），长连接推送不受风控影响
                            self._handle_link_message(method, msg.payload)
                        else:
                            self._observe_unknown_method(method, msg.payload)
                    except Exception as e:
                        self.log.error(f"处理消息出错 [method={method}]: {e}")
        except Exception as e:
            self.log.error(f"解析消息出错: {e}")

    def _handle_chat_message(self, chat_msg):

        # 弹幕全量推送已移除：弹幕提醒由行为监控定向触发
        """处理聊天消息"""
        self.last_chat_time = time.time()
        user = chat_msg.user.nick_name
        content = chat_msg.content
        level = chat_msg.user.pay_grade.level if hasattr(chat_msg.user, 'pay_grade') else 0

        # 处理用户ID：优先使用 id_str，如果 ID 为匿名特征值（如 111111, 0），则使用"用户名_等级"组合
        raw_id = chat_msg.user.id_str if hasattr(chat_msg.user, 'id_str') and chat_msg.user.id_str else str(chat_msg.user.id)
        if raw_id in ['0', '111111']:
            user_id = f"anon_{user}_{level}"
        else:
            user_id = raw_id

        # 行为监控：被监控用户发送弹幕——每场仅首次记录/推送，后续累计到下播总结
        try:
            from services.behavior_watch import should_notify_first_chat, record_session_chat, maybe_notify
            _first = should_notify_first_chat(self.live_id, self.current_session_id, user_id, user)
            record_session_chat(self.live_id, self.current_session_id, user_id, user,
                                time.strftime('%H:%M:%S'), str(content)[:50])
            if _first:
                maybe_notify('chat', user, user_id, self.live_id,
                             self.anchor_name, detail=str(content)[:20])
        except Exception:
            pass

        # 提取用户额外信息
        fans_club_level = 0
        if hasattr(chat_msg.user, 'fans_club') and chat_msg.user.fans_club and chat_msg.user.fans_club.data:
            fans_club_level = chat_msg.user.fans_club.data.level or 0
        gender = chat_msg.user.gender if hasattr(chat_msg.user, 'gender') else 0
        follower_count = 0
        following_count = 0
        if hasattr(chat_msg.user, 'follow_info') and chat_msg.user.follow_info:
            follower_count = chat_msg.user.follow_info.follower_count or 0
            following_count = chat_msg.user.follow_info.following_count or 0
        age_range = chat_msg.user.age_range if hasattr(chat_msg.user, 'age_range') else 0

        # 获取data_service（从app全局变量或monitored_room）
        data_service = self.monitored_room.manager.data_service

        # 构建包含等级图标、粉丝团图标和用户名的消息内容
        level_img_tag = f'<img src="/level_img/level_{level}.png" class="user-level-icon" alt="等级">' if level else ''
        fansclub_tag = f'<img src="/fansclub_img/fansclub_{fans_club_level}.png" class="fans-club-icon" alt="粉丝团">' if fans_club_level > 0 else ''
        message_content_html = f'{level_img_tag}{fansclub_tag} <span class="user-highlight" data-user-id="{user_id}" data-user-name="{user}">{user}</span>: {content}'

        is_gift_user = user in self.gift_users

        # 保存到数据库
        data_service.save_chat_message(
            self.live_id,
            live_session_id=self.current_session_id,
            anchor_name=self.anchor_name,
            user_id=user_id,
            user_name=user,
            user_level=level,
            content=content,
            is_gift_user=is_gift_user,
            fans_club_level=fans_club_level
        )

        # 更新场次弹幕计数
        if self.current_session_id:
            data_service.increment_session_stats(
                self.current_session_id,
                chat_count_delta=1
            )

        # 更新贡献表（弹幕计数 + 用户信息）
        self.monitored_room.update_contribution(
            user_id,
            user,
            chat_count=1,
            user_level=level,
            gender=gender,
            follower_count=follower_count,
            following_count=following_count,
            age_range=age_range,
            fans_club_level=fans_club_level
        ,
            honor_icon=_honor_of(chat_msg.user),
            user_sec_uid=_sec_of(chat_msg.user)
)

        # 通过Socket.IO推送到前端
        message_data = {
            'type': 'chat',
            'user': user,
            'user_id': user_id,
            'content': message_content_html,
            'is_gift_user': is_gift_user,
            'fans_club_level': fans_club_level,
            'gender': gender,
            'follower_count': follower_count,
            'following_count': following_count,
            'age_range': age_range,
        }
        self.socketio.emit(f'room_{self.live_id}', message_data, room=f'room_{self.live_id}')
        self.log.debug(f"发送弹幕消息: {user}: {content}")

    # ============ 飘屏弹幕识别 ============
    def _dump_screen_payload(self, label, payload, err):
        """飘屏消息解析失败时落盘原始 payload（decode_raw 分析用），每房间限 3 个。"""
        try:
            key = '_screen_dump_' + label
            n = getattr(self, key, 0)
            if n >= 3:
                return
            setattr(self, key, n + 1)
            import os as _os
            d = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))), 'data', 'linkmic_samples')
            _os.makedirs(d, exist_ok=True)
            fp = _os.path.join(d, 'screenfail_%s_%s_%d.bin' % (label, self.live_id, int(time.time())))
            with open(fp, 'wb') as f:
                f.write(payload)
            self.log.warning(f'[{label}] 解析失败已落盘 {fp} ({len(payload)}B): {err}')
        except Exception:
            pass

    def _handle_screen_chat(self, msg, label):
        """飘屏弹幕（醒目留言/特权弹幕）：识别 + 日志 + 存档，不进普通弹幕统计。

        身份一律取数字 id_str（与普通弹幕一致）：入库 user_id 列只有 50 位
        （sec_uid ~56 位会超长插入失败），行为监控 match_user 也只认数字 uid。
        """
        try:
            u = getattr(msg, 'user', None)
            if u is None or not (getattr(u, 'nick_name', '') or getattr(u, 'sec_uid', '')):
                raw = getattr(msg, 'user_info', b'') or b''
                if raw:
                    u = User().parse(raw)
            name = (getattr(u, 'nick_name', '') or '').strip() if u else ''
            sec = (getattr(u, 'sec_uid', '') or '').strip() if u else ''
            raw_id = (getattr(u, 'id_str', '') or '') if u else ''
            if not raw_id:
                raw_id = str(getattr(u, 'id', '') or '') if u else ''
            if raw_id in ('0', '111111'):
                raw_id = 'anon_%s_%s' % (name or 'user', (getattr(getattr(u, 'pay_grade', None), 'level', 0) or 0) if u else 0)
            content = (getattr(msg, 'content', '') or '').strip()
            now = int(time.time())
            self.log.info('[%s] 房间=%s(%s) %s: %s sec_uid=%s' % (
                label, self.live_id, self.anchor_name, name or '?', content[:60], sec or '-'))
            try:
                if self.current_session_id and content:
                    # 2026-09-18 修复：self.manager 不存在（本类无 manager 属性），
                    # 与普通弹幕路径统一走 monitored_room.manager
                    self.monitored_room.manager.data_service.save_chat_message(
                        self.live_id,
                        live_session_id=self.current_session_id,
                        anchor_name=self.anchor_name,
                        user_id=raw_id or ('screen_' + str(now)),
                        user_name=name or '匿名用户',
                        content=content,
                        is_gift_user=False,
                        message_type='screen' if label == '飘屏弹幕' else 'privilege',
                    )
            except Exception as e:
                self.log.warning(f'飘屏弹幕入库失败: {e}')
            try:
                from services.behavior_watch import should_notify_first_chat, record_session_chat, maybe_notify
                if raw_id and self.current_session_id:
                    _first = should_notify_first_chat(self.live_id, self.current_session_id, raw_id, name)
                    record_session_chat(self.live_id, self.current_session_id, raw_id, name,
                                        time.strftime('%H:%M:%S'), str(content)[:50])
                    if _first:
                        maybe_notify('chat', name, raw_id, self.live_id,
                                     self.anchor_name, detail=('【特权飘屏】' if label == '特权飘屏' else '【飘屏】') + content[:20])
            except Exception:
                pass
            with _SCREEN_CHAT_LOCK:
                try:
                    with open(_SCREEN_CHAT_PATH, encoding='utf-8') as f:
                        store = json.load(f)
                    if not isinstance(store, list):
                        store = []
                except Exception:
                    store = []
                store.append({
                    'label': label,
                    'user': name,
                    'sec_uid': sec,
                    'content': content[:200],
                    'live_id': self.live_id,
                    'anchor': self.anchor_name,
                    'ts': now,
                })
                if len(store) > 500:
                    store = store[-500:]
                tmp = _SCREEN_CHAT_PATH + '.tmp'
                with open(tmp, 'w', encoding='utf-8') as f:
                    json.dump(store, f, ensure_ascii=False, indent=1)
                os.replace(tmp, _SCREEN_CHAT_PATH)
        except Exception as e:
            self.log.debug(f'飘屏弹幕解析失败: {e}')

    def _handle_gift_message(self, gift_msg):

        # 礼物全量推送已移除：礼物提醒由行为监控定向触发
        """处理礼物消息

        礼物推送机制：
        1. 使用 trace_id 去重：防止同一消息重复处理
        2. 使用 group_id 组合连击：不依赖 send_type，所有礼物都可能是连击的
        """
        # 任何礼物消息到达都证明 Cookie 工作正常（在去重前记录）
        self.last_gift_time = time.time()
        # 礼物采集总开关：关闭时除首页账号外不采集——不入库/不更新贡献/不计行为/不推送
        if str(self.live_id) in config.HOME_COOKIE_LIVE_IDS:
            # 首页三账号：独立开关 gift_collect_home（2026-09-17）
            if not gift_collect_home_enabled():
                return
        elif not gift_collect_enabled():
            return
        # 获取data_service
        data_service = self.monitored_room.manager.data_service

        user = gift_msg.user.nick_name
        gift_name = gift_msg.gift.name
        gift_price = gift_msg.gift.diamond_count
        # 某些礼物的 API 返回价格不准确，按名称修正
        GIFT_PRICE_FIX = {
            '闪烁星河': 99,
            '点点星光': 9,
        }
        if gift_name in GIFT_PRICE_FIX:
            gift_price = GIFT_PRICE_FIX[gift_name]
        level = gift_msg.user.pay_grade.level if hasattr(gift_msg.user, 'pay_grade') else 0

        # 处理用户ID：优先使用 id_str，如果 ID 为匿名特征值（如 111111, 0），则使用"用户名_等级"组合
        raw_id = gift_msg.user.id_str if hasattr(gift_msg, 'id_str') and gift_msg.user.id_str else str(gift_msg.user.id)
        if raw_id in ['0', '111111']:
            user_id = f"anon_{user}_{level}"
        else:
            user_id = raw_id

        # 行为监控：被监控用户送出礼物——每场仅首次记录/推送，后续累计到下播总结
        try:
            from services.behavior_watch import should_notify_first_gift, maybe_notify
            gift_qty = 1
            try:
                repeat = getattr(gift_msg, 'repeat_count', 1) or 1
                group = getattr(gift_msg, 'group_count', 1) or 1
                gift_qty = int(repeat) * int(group)
            except Exception:
                gift_qty = 1
            if should_notify_first_gift(self.live_id, self.current_session_id, user_id, user):
                maybe_notify('gift', user, user_id, self.live_id,
                             self.anchor_name,
                             detail='【{}×{}】累计{}钻'.format(gift_name, gift_qty, gift_price * gift_qty))
        except Exception:
            pass

        # 提取用户额外信息
        fans_club_level = 0
        if hasattr(gift_msg.user, 'fans_club') and gift_msg.user.fans_club and gift_msg.user.fans_club.data:
            fans_club_level = gift_msg.user.fans_club.data.level or 0
        gender = gift_msg.user.gender if hasattr(gift_msg.user, 'gender') else 0
        follower_count = 0
        following_count = 0
        if hasattr(gift_msg.user, 'follow_info') and gift_msg.user.follow_info:
            follower_count = gift_msg.user.follow_info.follower_count or 0
            following_count = gift_msg.user.follow_info.following_count or 0
        age_range = gift_msg.user.age_range if hasattr(gift_msg.user, 'age_range') else 0

        # 获取 gift_id 和 group_id
        gift_id_str = str(gift_msg.gift_id) if hasattr(gift_msg, 'gift_id') else None
        group_id_str = str(gift_msg.group_id) if hasattr(gift_msg, 'group_id') else None

        # 获取用户头像
        avatar = None
        if hasattr(gift_msg.user, 'avatar_thumb') and gift_msg.user.avatar_thumb:
            avatar = gift_msg.user.avatar_thumb.url_list_list[0] if gift_msg.user.avatar_thumb.url_list_list else None

        # ========== 第一步：trace_id 去重 ==========
        trace_id = getattr(gift_msg, 'trace_id', None) or None

        if trace_id and trace_id in self.traceId_list:
            self.log.debug(f"礼物消息已处理过（trace_id去重）: trace_id={trace_id}")
            return

        # 记录新的 trace_id
        if trace_id:
            self.traceId_list.append(trace_id)
            # 限制 traceId_list 大小，防止内存泄漏
            if len(self.traceId_list) > 1000:
                self.traceId_list = self.traceId_list[-500:]

        self.log.debug(f"[礼物消息] user_id={user_id}, user_name={user}, gift_name={gift_name}, price={gift_price}, send_type={gift_msg.send_type}, group_id={group_id_str}, trace_id={trace_id}")

        # ========== 第二步：使用 group_id 组合连击礼物 ==========
        # 有 group_id 的礼物都可能是连击礼物（不依赖 send_type）
        if group_id_str:
            combo_key = f"{group_id_str}_{user_id}_{gift_id_str}"

            # 检查是否有 combo_count（连击计数）
            current_count = getattr(gift_msg, 'combo_count', None)

            if current_count is not None and current_count > 0:
                # ========== 连击礼物：使用 combo_count 跟踪 ==========
                # 获取每次连击的礼物数量
                per_combo_count = gift_msg.group_count if hasattr(gift_msg, 'group_count') else 1

                # 初始化或获取 combo 状态
                if combo_key not in self.monitored_room.combo_gifts:
                    self.monitored_room.combo_gifts[combo_key] = {
                        'last_count': 0,
                        'last_gift_count': 0,
                        'db_id': None,
                    }

                last_count = self.monitored_room.combo_gifts[combo_key]['last_count']

                # 检查重复：count 不变则跳过
                if current_count == last_count:
                    self.log.debug(f"连击礼物重复消息，跳过: combo_key={combo_key}, count={current_count}")
                    return

                # 检测 combo_count 回退（如抖音发送汇总消息导致 combo_count 变小）
                count_diff = current_count - last_count
                if count_diff < 0:
                    # combo_count 回退，重置为新序列
                    self.log.debug(
                        f"连击礼物 combo_count 回退，重置为新序列: combo_key={combo_key}, "
                        f"last_count={last_count}, current_count={current_count}, "
                        f"per_combo_count={per_combo_count}"
                    )
                    self.monitored_room.combo_gifts[combo_key] = {
                        'last_count': 0,
                        'last_gift_count': 0,
                        'db_id': None,
                    }

                # 更新状态
                self.monitored_room.combo_gifts[combo_key]['last_count'] = current_count

                # 总礼物数量 = 连击次数 × 每次数量
                gift_count = current_count * per_combo_count
                total_gift_value = gift_price * gift_count

                # 判断是插入新记录还是更新已有记录
                db_id = self.monitored_room.combo_gifts[combo_key]['db_id']
                is_new_record = (db_id is None)

                if is_new_record:
                    msg = data_service.save_gift_message(
                        self.live_id,
                        live_session_id=self.current_session_id,
                        anchor_name=self.anchor_name,
                        user_id=user_id,
                        user_name=user,
                        user_level=level,
                        gift_id=gift_id_str,
                        gift_name=gift_name,
                        gift_count=gift_count,
                        gift_price=gift_price,
                        total_value=total_gift_value,
                        send_type='combo',
                        group_id=group_id_str,
                        trace_id=trace_id,
                        fans_club_level=fans_club_level
                    )
                    if msg:
                        self.monitored_room.combo_gifts[combo_key]['db_id'] = msg.id
                    self.log.debug(f"连击礼物首次保存: {user} {gift_name}x{gift_count}, db_id={msg.id if msg else None}")
                else:
                    data_service.update_gift_message(
                        db_id,
                        gift_count=gift_count,
                        total_value=total_gift_value
                    )
                    self.log.debug(f"连击礼物更新记录: {user} {gift_name}x{gift_count}, db_id={db_id}")

                # 计算本次增量（用于统计和推送）
                # 使用总礼物数量差值，而非 count_diff * per_combo_count
                # 因为 group_count 在同一连击序列中可能变化
                last_gift_count = self.monitored_room.combo_gifts[combo_key]['last_gift_count']
                partial_count = gift_count - last_gift_count
                self.monitored_room.combo_gifts[combo_key]['last_gift_count'] = gift_count
                partial_value = gift_price * partial_count

                # 防护：跳过非正增量，防止任何情况下产生负数统计
                if partial_count <= 0:
                    self.log.warning(
                        f"连击礼物增量异常，跳过统计更新: combo_key={combo_key}, "
                        f"gift_count={gift_count}, last_gift_count={last_gift_count}, "
                        f"partial_count={partial_count}"
                    )
                    # 数据库记录已更新（总量是正确的），只跳过增量统计和推送
                    if gift_msg.repeat_end == 1:
                        del self.monitored_room.combo_gifts[combo_key]
                    return

                self.total_income += partial_value
                self.gift_users.add(user)
                self.monitored_room.stats['total_income'] = self.total_income
                self.monitored_room.update_contribution(
                    user_id,
                    user,
                    gift_value=partial_value,
                    gift_count=partial_count,
                    user_avatar=avatar,
                    user_level=level,
                    gender=gender,
                    follower_count=follower_count,
                    following_count=following_count,
                    age_range=age_range,
                    fans_club_level=fans_club_level
                ,
                    honor_icon=_honor_of(gift_msg.user),
                    user_sec_uid=_sec_of(gift_msg.user)
)

                # 更新场次统计
                if self.current_session_id:
                    data_service.increment_session_stats(
                        self.current_session_id,
                        income_delta=partial_value,
                        gift_count_delta=partial_count
                    )

                # 推送前端
                level_img_tag = f'<img src="/level_img/level_{level}.png" class="user-level-icon" alt="等级">' if level else ''
                fansclub_tag = f'<img src="/fansclub_img/fansclub_{fans_club_level}.png" class="fans-club-icon" alt="粉丝团">' if fans_club_level > 0 else ''
                if gift_msg.repeat_end == 1:
                    gift_message_content_html = f'{level_img_tag}{fansclub_tag} <span class="user-highlight" data-user-id="{user_id}" data-user-name="{user}">{user}</span> 连击完成！赠送了 {gift_count} 个 {gift_name} (价值{total_gift_value}钻石)'
                    is_combo_end = True
                else:
                    gift_message_content_html = f'{level_img_tag}{fansclub_tag} <span class="user-highlight" data-user-id="{user_id}" data-user-name="{user}">{user}</span> 连击中... {gift_name}x{gift_count} (本次+{partial_count})'
                    is_combo_end = False

                message_data = {
                    'type': 'gift',
                    'user': user,
                    'user_id': user_id,
                    'gift_name': gift_name,
                    'gift_count': partial_count,
                    'gift_price': gift_price,
                    'total_value': partial_value,
                    'content': gift_message_content_html,
                    'combo_count': current_count,
                    'is_combo_end': is_combo_end,
                    'fans_club_level': fans_club_level,
                    'gender': gender,
                    'follower_count': follower_count,
                    'following_count': following_count,
                    'age_range': age_range,
                }
                self.socketio.emit(f'room_{self.live_id}', message_data, room=f'room_{self.live_id}')

                # 连击结束时清理内存
                if gift_msg.repeat_end == 1:
                    del self.monitored_room.combo_gifts[combo_key]

                return

            # ========== 有 group_id 但没有 combo_count：普通礼物 ==========
            # 检查是否已处理过（防止 group_id 重复）
            if combo_key in self.monitored_room.combo_gifts:
                self.log.debug(f"普通礼物重复消息（group_id去重），跳过: combo_key={combo_key}")
                return

            # 标记为已处理
            self.monitored_room.combo_gifts[combo_key] = {
                'last_count': 0,
                'last_gift_count': 0,
                'db_id': None,
            }

            # 连击结束时清理内存
            if gift_msg.repeat_end == 1:
                self.monitored_room.combo_gifts.pop(combo_key, None)

            gift_count = gift_msg.group_count
            total_gift_value = gift_price * gift_count

            self.total_income += total_gift_value
            self.gift_users.add(user)
            self.monitored_room.stats['total_income'] = self.total_income
            self.monitored_room.update_contribution(
                user_id,
                user,
                gift_value=total_gift_value,
                gift_count=gift_count,
                user_avatar=avatar,
                user_level=level,
                gender=gender,
                follower_count=follower_count,
                following_count=following_count,
                age_range=age_range,
                fans_club_level=fans_club_level
            ,
                honor_icon=_honor_of(gift_msg.user),
                user_sec_uid=_sec_of(gift_msg.user)
)

            data_service.save_gift_message(
                self.live_id,
                live_session_id=self.current_session_id,
                anchor_name=self.anchor_name,
                user_id=user_id,
                user_name=user,
                user_level=level,
                gift_id=gift_id_str,
                gift_name=gift_name,
                gift_count=gift_count,
                gift_price=gift_price,
                total_value=total_gift_value,
                send_type='normal',
                group_id=group_id_str,
                trace_id=trace_id,
                fans_club_level=fans_club_level
            )

            if self.current_session_id:
                data_service.increment_session_stats(
                    self.current_session_id,
                    income_delta=total_gift_value,
                    gift_count_delta=gift_count
                )

            level_img_tag = f'<img src="/level_img/level_{level}.png" class="user-level-icon" alt="等级">' if level else ''
            fansclub_tag = f'<img src="/fansclub_img/fansclub_{fans_club_level}.png" class="fans-club-icon" alt="粉丝团">' if fans_club_level > 0 else ''
            gift_message_content_html = f'{level_img_tag}{fansclub_tag} <span class="user-highlight" data-user-id="{user_id}" data-user-name="{user}">{user}</span> 赠送了 {gift_count} 个 {gift_name} (价值{gift_price}钻石)'

            message_data = {
                'type': 'gift',
                'user': user,
                'user_id': user_id,
                'gift_name': gift_name,
                'gift_count': gift_count,
                'gift_price': gift_price,
                'total_value': total_gift_value,
                'content': gift_message_content_html,
                'fans_club_level': fans_club_level,
                'gender': gender,
                'follower_count': follower_count,
                'following_count': following_count,
                'age_range': age_range,
            }
            self.socketio.emit(f'room_{self.live_id}', message_data, room=f'room_{self.live_id}')
            self.log.debug(f"发送礼物消息: {user} 送出了 {gift_name}x{gift_count},单价{gift_price},总价值{total_gift_value}")
            return

        # ========== 兜底逻辑：无 group_id 的礼物 ==========
        self.log.debug(f"[礼物消息-兜底] user={user}, gift={gift_name}, 无group_id")
        gift_count = gift_msg.group_count
        total_gift_value = gift_price * gift_count

        self.total_income += total_gift_value
        self.gift_users.add(user)
        self.monitored_room.stats['total_income'] = self.total_income
        self.monitored_room.update_contribution(
            user_id,
            user,
            gift_value=total_gift_value,
            gift_count=gift_count,
            user_avatar=avatar,
            user_level=level,
            gender=gender,
            follower_count=follower_count,
            following_count=following_count,
            age_range=age_range,
            fans_club_level=fans_club_level
        ,
            honor_icon=_honor_of(gift_msg.user),
            user_sec_uid=_sec_of(gift_msg.user)
)

        data_service.save_gift_message(
            self.live_id,
            live_session_id=self.current_session_id,
            anchor_name=self.anchor_name,
            user_id=user_id,
            user_name=user,
            user_level=level,
            gift_id=gift_id_str,
            gift_name=gift_name,
            gift_count=gift_count,
            gift_price=gift_price,
            total_value=total_gift_value,
            send_type='normal',
            group_id=group_id_str,
            trace_id=trace_id,
            fans_club_level=fans_club_level
        )

        if self.current_session_id:
            data_service.increment_session_stats(
                self.current_session_id,
                income_delta=total_gift_value,
                gift_count_delta=gift_count
            )

        level_img_tag = f'<img src="/level_img/level_{level}.png" class="user-level-icon" alt="等级">' if level else ''
        fansclub_tag = f'<img src="/fansclub_img/fansclub_{fans_club_level}.png" class="fans-club-icon" alt="粉丝团">' if fans_club_level > 0 else ''
        gift_message_content_html = f'{level_img_tag}{fansclub_tag} <span class="user-highlight" data-user-id="{user_id}" data-user-name="{user}">{user}</span> 赠送了 {gift_count} 个 {gift_name} (价值{gift_price}钻石)'

        message_data = {
            'type': 'gift',
            'user': user,
            'user_id': user_id,
            'gift_name': gift_name,
            'gift_count': gift_count,
            'gift_price': gift_price,
            'total_value': total_gift_value,
            'content': gift_message_content_html,
            'fans_club_level': fans_club_level,
            'gender': gender,
            'follower_count': follower_count,
            'following_count': following_count,
            'age_range': age_range,
        }
        self.socketio.emit(f'room_{self.live_id}', message_data, room=f'room_{self.live_id}')
        self.log.debug(f"发送礼物消息: {user} 送出了 {gift_name}x{gift_count},单价{gift_price},总价值{total_gift_value}")

    def _build_like_dedupe_key(self, like_msg, user_id: str, count: int, total: int):
        """构建点赞消息去重键，优先使用平台消息 ID。"""
        common = getattr(like_msg, 'common', None)
        msg_id = getattr(common, 'msg_id', None) if common else None
        if msg_id:
            return f"msg:{msg_id}"

        detail = getattr(like_msg, 'double_like_detail', None)
        seq_id = getattr(detail, 'seq_id', None) if detail else None
        if seq_id:
            return f"seq:{user_id}:{seq_id}:{count}:{total}"

        return None

    @staticmethod
    def _apply_like_delta(stats: dict, count: int, total: int) -> int:
        """更新 stats 点赞字段，返回本次「监控期间真实增量」（用于用户贡献归属等增量场景）。

        语义：
        - 平台给了 total>0：stats[total_like_count] 直接取平台上报的直播间累计总数
          （与直播间页面显示一致），real_delta = max(0, total - last_seen)。
        - 平台没给 total（total<=0）且 count>0：兜底累计 count。
        """
        if total > 0:
            last_seen = stats.get('like_last_seen_total')
            if last_seen is None:
                # 首条消息：只建立水位，不计增量
                stats['like_last_seen_total'] = total
                stats['total_like_count'] = total
                return 0
            real_delta = max(0, total - last_seen)
            stats['like_last_seen_total'] = max(last_seen, total)
            stats['total_like_count'] = max(last_seen, total)
            return real_delta
        if count > 0:
            stats['total_like_count'] = int(stats.get('total_like_count') or 0) + count
            return count
        return 0

    def _handle_like_message(self, like_msg):
        """处理点赞消息：用 platform total 差值入账「监控期间增量」，按 count 归属用户�����"""
        user = like_msg.user.nick_name
        level = like_msg.user.pay_grade.level if hasattr(like_msg.user, 'pay_grade') else 0

        raw_id = like_msg.user.id_str if hasattr(like_msg.user, 'id_str') and like_msg.user.id_str else str(like_msg.user.id)
        if raw_id in ['0', '111111']:
            user_id = f"anon_{user}_{level}"
        else:
            user_id = raw_id

        count = int(like_msg.count or 0)
        total = int(like_msg.total or 0)
        dedupe_key = self._build_like_dedupe_key(like_msg, user_id, count, total)
        if dedupe_key and dedupe_key in self.like_message_keys:
            self.log.debug(f"点赞消息已处理过，跳过: key={dedupe_key}")
            return

        if dedupe_key:
            self.like_message_keys.append(dedupe_key)
            if len(self.like_message_keys) > 2000:
                self.like_message_keys = self.like_message_keys[-1000:]

        stats = self.monitored_room.stats
        real_delta = self._apply_like_delta(stats, count, total)

        self.log.info(
            f"【点赞】[{user_id}]{user} msg+{count}, 平台total={total}, "
            f"监控增量+{real_delta}, 累计{stats.get('total_like_count', 0)}"
        )

        fans_club_level = 0
        if hasattr(like_msg.user, 'fans_club') and like_msg.user.fans_club and like_msg.user.fans_club.data:
            fans_club_level = like_msg.user.fans_club.data.level or 0

        # 提取用户头像，避免「只点过赞、没送过礼物」的用户在榜单里没头像
        avatar = None
        if hasattr(like_msg.user, 'avatar_thumb') and like_msg.user.avatar_thumb:
            avatar = like_msg.user.avatar_thumb.url_list_list[0] if like_msg.user.avatar_thumb.url_list_list else None

        data_service = self.monitored_room.manager.data_service

        # 用户贡献榜按消息 count 归属（total 差值无法归属到具体用户）
        if count > 0:
            self.monitored_room.update_contribution(
                user_id,
                user,
                like_count=count,
                user_avatar=avatar,
                user_level=level,
                fans_club_level=fans_club_level
            ,
                honor_icon=_honor_of(like_msg.user),
                user_sec_uid=_sec_of(like_msg.user)
)

        # 场次点赞数：平台给了 total 时直接覆盖为直播间真实总数（与直播间页面显示一致），
        # 5s 节流写库（比逐条 increment 写入更少）；平台没给 total 才兜底按增量累计
        if self.current_session_id:
            if total > 0:
                now = time.time()
                if (int(total) != int(stats.get('like_total_written') or -1)
                        and now - (stats.get('like_total_write_ts') or 0) >= 5):
                    try:
                        data_service.set_session_like_total(self.current_session_id, total)
                        stats['like_total_written'] = int(total)
                        stats['like_total_write_ts'] = now
                    except Exception as e:
                        self.log.debug(f"覆盖场次点赞总数失败: {e}")
            elif real_delta > 0:
                data_service.increment_session_stats(
                    self.current_session_id,
                    like_count_delta=real_delta
                )

        if real_delta <= 0 and count <= 0:
            return

        current_session_data = None
        if self.current_session_id:
            session = data_service.get_current_live_session(self.live_id)
            if session:
                current_session_data = {
                    'id': session.id,
                    'start_time': session.start_time.isoformat() if session.start_time else None,
                    'end_time': session.end_time.isoformat() if session.end_time else None,
                    'status': session.status,
                    'total_income': session.total_income,
                    'total_gift_count': session.total_gift_count,
                    'total_chat_count': session.total_chat_count,
                    'total_like_count': session.total_like_count,
                    'peak_viewer_count': session.peak_viewer_count
                }

        self.socketio.emit(f'room_{self.live_id}_stats', {
            'current_user_count': stats['current_user_count'],
            'total_user_count': stats['total_user_count'],
            'total_like_count': stats.get('total_like_count', 0),
            'total_income': stats['total_income'],
            'contributor_count': stats['contributor_count'],
            'current_session': current_session_data,
            'like_rank_list': self.monitored_room.get_like_rank(100),
        }, room=f'room_{self.live_id}')

    def _handle_room_stats(self, stats):
        """RoomStats 在线人数：与 RoomUserSeq 双源并轨，峰值取两源最大（精确整数 total）。"""
        try:
            current = stats.total
            if current and current > 0:
                self.monitored_room.stats['current_user_count'] = current
                self.monitored_room.last_stats['current_user_count'] = current
                self.current_viewer_count = current
                if current > self.max_viewer_count:
                    self.max_viewer_count = current
                    if self.current_session_id:
                        data_service = self.monitored_room.manager.data_service
                        data_service.update_session_stats(
                            self.current_session_id,
                            peak_viewer_count=self.max_viewer_count
                        )
        except Exception:
            pass

    def _handle_stats_message(self, stats_msg):
        """处理统计消息"""
        current = stats_msg.total
        total = stats_msg.total_pv_for_anchor

        # 更新统计信息
        if current is not None and current >= 0:
            self.monitored_room.stats['current_user_count'] = current
            self.monitored_room.last_stats['current_user_count'] = current
            self.current_viewer_count = current

            # 更新峰值观看人数
            if current > self.max_viewer_count:
                self.max_viewer_count = current
                # 同步更新到数据库的场次记录
                if self.current_session_id:
                    data_service = self.monitored_room.manager.data_service
                    data_service.update_session_stats(
                        self.current_session_id,
                        peak_viewer_count=self.max_viewer_count
                    )

        if total is not None and total != '':
            # 将格式化的数字（如'46.8万'）转换为整数
            total_numeric = parse_formatted_number(total)
            self.monitored_room.stats['total_user_count'] = total_numeric
            self.monitored_room.last_stats['total_user_count'] = total_numeric

        # 只统计当前场次送过礼物的用户数量（score > 0）
        self.monitored_room.stats['contributor_count'] = sum(
            1 for v in self.monitored_room.user_contributions.values()
            if v['score'] > 0
        )

        # 获取贡献榜
        rank_list = self.monitored_room.get_contribution_rank(100)

        # 获取当前场次数据用于实时推送
        current_session_data = None
        if self.current_session_id:
            data_service = self.monitored_room.manager.data_service
            # 从数据库重新获取最新场次数据
            session = data_service.get_current_live_session(self.live_id)
            if session:
                current_session_data = {
                    'id': session.id,
                    'start_time': session.start_time.isoformat() if session.start_time else None,
                    'end_time': session.end_time.isoformat() if session.end_time else None,
                    'status': session.status,
                    'total_income': session.total_income,
                    'total_gift_count': session.total_gift_count,
                    'total_chat_count': session.total_chat_count,
                    'total_like_count': session.total_like_count,
                    'peak_viewer_count': session.peak_viewer_count
                }

        # 获取最新房间状态
        room = data_service.get_live_room(self.live_id)
        room_status = room.status if room else None
        room_error_message = room.error_message if room else None

        # 通过Socket.IO推送到前端
        self.socketio.emit(f'room_{self.live_id}_stats', {
            'room_status': room_status,  # 新增：监控状态
            'room_error_message': room_error_message,
            'current_user_count': self.monitored_room.stats['current_user_count'],
            'total_user_count': self.monitored_room.stats['total_user_count'],
            'total_like_count': self.monitored_room.stats.get('total_like_count', 0),
            'total_income': self.monitored_room.stats['total_income'],
            'contributor_count': self.monitored_room.stats['contributor_count'],
            'contributor_info': rank_list,
            'current_session': current_session_data,
            'like_rank_list': self.monitored_room.get_like_rank(100),
        }, room=f'room_{self.live_id}')
        self.log.debug(f"发送直播间统计: 当前{current}, 累计{total}, 总收入{self.total_income}, 贡献者数{len(self.monitored_room.user_contributions)}")

    def _end_current_session(self, reason: str = "连接关闭"):
        """安全地结束当前直播场次（如果存在）"""
        if self.current_session_id:
            data_service = self.monitored_room.manager.data_service
            session_id = self.current_session_id
            # 下播粉丝数：用于计算本场新增粉丝（下播 - 开播）
            try:
                from services.anchor_info import get_anchor_follower_count
                _fol = get_anchor_follower_count(self.live_id)
                if _fol:
                    data_service.update_session_follower_end(session_id, _fol)
            except Exception as _e:
                self.log.warning(f"获取下播粉丝数失败: {_e}")
            # 场次终值快照：统计每 60s 落一拍，最后一段（最长 1 分钟）的
            # 累计观看/点赞会丢失（实测比第三方平台少 ~1%）。WS 断开时内存里
            # 仍有最新累计值，这里补拍一拍最终快照，终值即完整。
            try:
                _st = self.monitored_room.stats
                data_service.save_room_stats(
                    self.live_id,
                    anchor_name=self.anchor_name or getattr(self.monitored_room, 'anchor_name', None),
                    current_user_count=_st.get('current_user_count', 0),
                    total_user_count=_st.get('total_user_count', 0),
                    total_like_count=_st.get('total_like_count', 0),
                    total_income=_st.get('total_income', 0),
                    contributor_count=_st.get('contributor_count', 0),
                )
            except Exception as _e:
                self.log.debug(f"场次终值快照补拍失败: {_e}")
            try:
                from services.behavior_watch import flush_session_gifts, flush_session_chats
                _g = flush_session_gifts(self.live_id, session_id, self.anchor_name)
                _c = flush_session_chats(self.live_id, session_id, self.anchor_name)
                if _g or _c:
                    self.log.info(f"检测总结已记录: 礼物 {_g} 人, 弹幕总结 {_c} 人")
            except Exception as _e:
                self.log.warning(f"检测总结失败: {_e}")
            success = data_service.end_live_session(
                session_id,
                peak_viewer_count=self.max_viewer_count
            )
            if success:
                self.log.info(f"结束直播场次: session_id={session_id}, 峰值观看人数={self.max_viewer_count}, 原因={reason}")

                # 获取刚结束的场次数据，推送给前端
                from models.database import LiveSession

                db_session = data_service.get_session()
                try:
                    session = db_session.query(LiveSession).filter(LiveSession.id == session_id).first()
                    if session:
                        current_session_data = {
                            'id': session.id,
                            'start_time': session.start_time.isoformat() if session.start_time else None,
                            'end_time': session.end_time.isoformat() if session.end_time else None,
                            'status': session.status,
                            'total_income': session.total_income,
                            'total_gift_count': session.total_gift_count,
                            'total_chat_count': session.total_chat_count,
                            'total_like_count': session.total_like_count,
                            'peak_viewer_count': session.peak_viewer_count
                        }

                        # 获取最新房间状态
                        room = data_service.get_live_room(self.live_id)
                        room_status = room.status if room else None
                        room_error_message = room.error_message if room else None

                        # 推送状态更新给前端
                        self.socketio.emit(f'room_{self.live_id}_stats', {
                            'room_status': room_status,  # 新增：监控状态
                            'room_error_message': room_error_message,
                            'current_user_count': self.monitored_room.stats['current_user_count'],
                            'total_user_count': self.monitored_room.stats['total_user_count'],
                            'total_like_count': self.monitored_room.stats.get('total_like_count', 0),
                            'total_income': self.monitored_room.stats['total_income'],
                            'contributor_count': self.monitored_room.stats['contributor_count'],
                            'contributor_info': [],
                            'current_session': current_session_data,
                            'like_rank_list': [],
                        }, room=f'room_{self.live_id}')
                        self.log.info(f"推送直播结束状态更新: session_id={session.id}, status={session.status}")
                finally:
                    db_session.close()
            else:
                self.log.warning(f"结束直播场次失败: session_id={session_id}")
            self.current_session_id = None
            return True
        return False

    def _wsOnOpen(self, ws):
        """WebSocket连接建立"""
        self.ws_open_time = time.time()
        self._fetcher.record_websocket_open()
        threading.Thread(target=self._fetcher._sendHeartbeat, daemon=True).start()
        self.log.success("WebSocket连接已建立")
        self._death_ts = None
        # 主连接就绪后启动备连接（缓冲模式，仅 WS_STANDBY_LIVE_IDS 中的房间）
        if self._standby_enabled:
            self._ensure_standby()

        # 重置计数器（连接成功说明开播了）
        self.monitored_room.reset_offline_counter()
        self.monitored_room.reconnect_count = 0

        # 获取并更新主播信息
        try:
            anchor_info = self._fetcher.anchor_info
            anchor_name = anchor_info.get('anchor_name')
            if anchor_name or anchor_info.get('anchor_id'):
                data_service = self.monitored_room.manager.data_service
                # 头像：优先走用户资料接口（enter 的 avatar_thumb 经常缺失且可能过期），
                # 每次连上刷新一次，保证主播换头像后下次开播即同步；
                # 都拿不到时保留库中旧值，不覆盖为 NULL
                avatar_url = anchor_info.get('avatar_url')
                try:
                    from services.anchor_info import get_anchor_avatar
                    avatar_url = get_anchor_avatar(self.live_id) or avatar_url
                except Exception:
                    pass
                room_updates = {
                    'anchor_name': anchor_name,
                    'anchor_id': anchor_info.get('anchor_id'),
                }
                if avatar_url:
                    room_updates['avatar_url'] = avatar_url
                data_service.update_live_room(self.live_id, **room_updates)

                # 更新 MonitoredRoom 的 anchor_name
                self.monitored_room.anchor_name = anchor_name
                self.anchor_name = anchor_name

                # 获取到主播名字后，更新日志上下文：显示为 "主播名(live_id)" 或 "(live_id)"
                room_display = f"{anchor_name}({self.live_id})" if anchor_name else f"({self.live_id})"
                self.log = get_logger("handlers", room_display)

                # 同时更新核心抓取器的日志上下文
                self._fetcher.update_log_context(anchor_name)

                self.log.info(f"更新主播信息: {anchor_info}")
        except Exception as e:
            self.log.warning(f"获取主播信息失败: {e}")

        # 检查或创建直播场次
        data_service = self.monitored_room.manager.data_service
        current_session = data_service.get_current_live_session(self.live_id)

        if current_session:
            # 已有进行中的场次，继续使用
            self.current_session_id = current_session.id
            self.anchor_name = current_session.anchor_name
            self.log.info(f"继续现有直播场次: session_id={self.current_session_id}")

            # 只有在本地缓存为空时才从数据库加载（避免覆盖已存在的实时数据）
            if not self.monitored_room.user_contributions:
                self.log.info("本地贡献榜为空，从数据库加载")
                session_contributors = data_service.get_session_contributors(self.live_id, current_session.id, limit=1000)
                for contributor in session_contributors:
                    # get_session_contributors 返回的是 Dict，使用字典访问
                    self.monitored_room.user_contributions[contributor['user_id']] = {
                        'user_name': contributor['nickname'],
                        'score': contributor['contribution_value'],
                        'avatar': contributor['user_avatar'],
                        'gift_count': contributor['gift_count'],
                        'like_count': contributor.get('like_count', 0),
                        'user_level': contributor.get('user_level', 0),
                        'fans_club_level': contributor.get('fans_club_level', 0)
                    }
                self.log.info(f"从数据库加载了 {len(session_contributors)} 个贡献者到本地缓存")
            else:
                self.log.info(f"本地已有 {len(self.monitored_room.user_contributions)} 个贡献者，跳过数据库加载")
        else:
            # 创建新的直播场次
            # 清空本地贡献榜缓存（新场次）
            old_count = len(self.monitored_room.user_contributions)
            self.monitored_room.user_contributions.clear()
            self.log.info(f"新直播场次：清空本地贡献榜缓存（清除了{old_count}个用户）")

            # 重置本场点赞基线，避免遗留上一场的累计值
            self.monitored_room.stats['total_like_count'] = 0
            self.monitored_room.stats['like_last_seen_total'] = None
            self.monitored_room.stats.pop('like_total_written', None)
            self.monitored_room.stats.pop('like_total_write_ts', None)

            # 开播粉丝数：enter 接口的 user 对象不含粉丝数，last_follower_count
            # 通常为 None，此时兜底走用户资料接口实时获取
            fol_start = getattr(self._fetcher, 'last_follower_count', None)
            if not fol_start:
                try:
                    from services.anchor_info import get_anchor_follower_count
                    fol_start = get_anchor_follower_count(self.live_id)
                except Exception as _e:
                    self.log.warning(f"获取开播粉丝数失败: {_e}")
                    fol_start = None

            # 开播记录时间口径：优先取轮询「检测到开播」的时刻（早于 WS 建立
            # 几百毫秒到数秒不等），与竞品显示口径一致；取不到再落到当前时刻
            # 开播粉丝团总人数：webcast/user/profile（主cookie），计算新增粉丝团
            try:
                from services.anchor_info import get_anchor_fansclub_total
                fc_start = get_anchor_fansclub_total(self.live_id, self._fetcher)
            except Exception:
                fc_start = None

            detected_at = getattr(self.monitored_room, 'detected_live_at', None)
            # 开播时间回填 v2（09-21）：内存值在容器重启后会丢失/被重置为重启
            # 时刻，改查数据库最近一次 detected 命中（6h 内、其后无 not_live
            # 反证），与内存值取更早者=真实开播时刻
            try:
                import datetime as _dt
                from models.database import SystemEvent as _SE
                _now = _dt.datetime.now()
                _from = _now - _dt.timedelta(hours=6)
                _sess = data_service.get_session()
                try:
                    _last_not = (_sess.query(_SE)
                                   .filter(_SE.live_id == self.live_id,
                                           _SE.event_type == 'not_live',
                                           _SE.created_at >= _from)
                                   .order_by(_SE.created_at.desc()).first())
                    _db_hit = (_sess.query(_SE)
                                  .filter(_SE.live_id == self.live_id,
                                          _SE.event_type == 'detected',
                                          _SE.created_at >= _from,
                                          _SE.created_at <= _now)
                                  .order_by(_SE.created_at.desc()).first())
                    if _last_not and _db_hit and _db_hit.created_at <= _last_not.created_at:
                        _db_hit = None  # 命中之后已有未开播反证，作废
                finally:
                    _sess.close()
                if _db_hit:
                    _cands = [t for t in (detected_at, _db_hit.created_at) if t]
                    if _cands:
                        detected_at = min(_cands)
            except Exception:
                pass
            # 重开新鲜度守卫(10-23):detected_at 早于上一场下播 => 陈旧值(抄了上一场检测时刻),
            # 作废改用当前时刻,避免新场次开播时间显示成上一场的时间
            try:
                if detected_at:
                    _last_end = data_service.last_live_end_time(self.live_id)
                    if _last_end and detected_at <= _last_end:
                        self.log.info('detected_at 早于上一场下播,重开用当前时刻')
                        detected_at = None
            except Exception:
                pass
            new_session = data_service.create_live_session(
                self.live_id,
                anchor_name=self.anchor_name,
                status='live',
                follower_count_start=fol_start,
                fansclub_start=fc_start,
                **({'start_time': detected_at} if detected_at else {})
            )
            if detected_at and new_session:
                self.log.info(f"场次开播时间采用检测命中时刻: {detected_at.strftime('%H:%M:%S')}")
            if new_session:
                self.current_session_id = new_session.id
                self.current_viewer_count = 0
                self.max_viewer_count = 0
                # 新场次创建=上一场连麦必然已结束,清滞留状态(10-24 兜底)
                if getattr(self, '_linkmic_active', None):
                    self.log.info('新场次创建,清理上一场连麦滞留状态')
                    self._linkmic_active = set()
                    self._linkmic_miss = {}
                    self._linkmic_seen_ts = {}
                self.log.info(f"创建新直播场次: session_id={self.current_session_id}")

                # 开播通知：走「启动即连 WS」路径（容器重启后恢复监控、面板手动启动等）
                # 时也会新建场次，但该路径不经过轮询检测的 notify 分支——黑白 09-05
                # 14:48 开播无推送即此漏洞。这里补发开播通知；轮询路径检测到开播
                # 会先发通知再连 WS，届时此处已有进行中场次走「继续现有场次」分支，
                # 不会重复发。
                try:
                    _ds_ws = self.monitored_room.manager.data_service
                    if _ds_ws.recently_ended(self.live_id, 120):
                        self.log.info(f"开播通知去重(距上次下播<2分钟,场次 {self.current_session_id})")
                    else:
                        from api.mini_program import notify_event
                        anchor = self.anchor_name or self.live_id
                        title = getattr(self._fetcher, 'last_room_title', None)
                        notify_event('live', streamer_name=anchor, streamer_id=self.live_id, title=title)
                        self.log.info(f"开播通知已触发（场次 {self.current_session_id}）")
                except Exception as _e:
                    self.log.warning(f"开播通知发送失败: {_e}")

        # 更新直播间状态
        data_service.update_live_room_status(self.live_id, 'monitoring')

    def _wsOnError(self, ws, error):
        """WebSocket错误"""
        error_str = str(error)
        # 502 错误是抖音服务器端问题，降低日志级别并给出更友好的提示
        if "502" in error_str or "Bad Gateway" in error_str:
            self.log.warning(f"抖音服务器暂时无响应 (502)，将在重连间隔后自动重试")
        else:
            self.log.error(f"WebSocket错误: {error}")

    def _handle_link_message(self, method, payload):
        """连麦类 WS 消息处理（WS 消息流连麦检测）。

        enter 的 linker_map 已被抖音降级清空（2026-09-08 实测），连麦检测
        数据源改走 WS 长连接：WebcastLinkmicPlayModeUpdateScoreMessage 全量
        携带 linker_<uid>_<room> 列表（含昵称），对比集合变化即上/下麦事件。
        其余 Link 类消息保留 30s 频控采样观测。"""
        try:
            data = bytes(payload)
            now = time.time()
            if now - self._link_obs_last.get(method, 0) >= 30:
                self._link_obs_last[method] = now
                head = data[:48].hex()
                text = data[:600].decode('utf-8', errors='ignore')
                text = re.sub(r'[^\w一-鿿@:. ]', ' ', text)
                text = re.sub(r'\s+', ' ', text).strip()[:150]
                self.log.info(f"[连麦观测] {method} len={len(data)} head={head} text={text}")
            # 注意：PlayModeUpdateScore 的 linker_ 列表经实测是连麦/PK 双方
            # 房间的贡献用户轮播（每条换一批人），不是在麦快照——拿它做集合
            # 对比会产生全假上下麦事件（2026-09-09 凌晨教训，已回退停用）。
            # 真正的上下麦候选信号是 WebcastLinkMessage（带具体用户对象与
            # 动作字段），这里对它做强化观测积累样本，等真实上下麦时间点
            # 标定动作语义后再实现精确检测。
            if method in ('WebcastLinkMicMethod', 'LinkMicMethod'):
                # PK 比分指纹（领先/落后）只出现在主播 PK 连麦：120s 内视为
                # PK 状态，期间忽略一切连麦成员事件（用户口径：PK 不要）
                lm_now = time.time()
                if b'\xe9\xa2\x86\xe5\x85\x88' in data or b'\xe8\x90\xbd\xe5\x90\x8e' in data:
                    self._pk_seen_at = lm_now
            if method == 'WebcastFansclubMessage':
                fc_now = time.time()
                if fc_now - self._link_obs_last.get('_fansclub', 0) >= 300:
                    self._link_obs_last['_fansclub'] = fc_now
                    # 样本落盘已停用(10-19):载体弃用+标定完成,观测日志保留
                    if False and self._sample_has_monitored_uid(data):
                        try:
                            sdir = os.path.join(os.path.dirname(os.path.dirname(
                                os.path.abspath(__file__))), 'data', 'linkmic_samples')
                            os.makedirs(sdir, exist_ok=True)
                            fname = f"fansclub_{int(fc_now)}_{self.live_id}_{len(data)}.bin"
                            with open(os.path.join(sdir, fname), 'wb') as f:
                                f.write(data)
                            self.log.info(f"[连麦观测] FansclubMessage已存样本 {fname}")
                        except Exception as se:
                            self.log.debug(f"[连麦观测] 粉丝团样本落盘失败: {se}")
                    # 2026-10-04 停用:该消息实为粉丝团活跃快照而非在麦名单,
                    # 发弹幕/互动即上榜,字节匹配必然误报(实测定罪)。载体换
                    # WebcastLinkMessage 结构化解析(见 _detect_monitored_linkmic_v2)
            if method == 'WebcastLinkMessage':
                lm_now = time.time()
                # 心跳消息（len<1000，40s 周期）只代表"连麦存活"，信息量固定不采样；
                # 大消息=连麦成员变化事件（含用户对象），记 600 字节 hex 用于
                # 定位用户 uid 的二进制形态（目标：直接搜被监控用户 uid 字节）
                self._detect_monitored_linkmic_v2(payload)
                if len(data) >= 1000:
                    key = f'_linkmsg_{len(data)}'
                    if lm_now - self._link_obs_last.get(key, 0) >= 10:
                        self._link_obs_last[key] = lm_now
                        # 样本过滤：只落含监控 uid 的样本（09-18 防无限增长）
                        if self._sample_has_monitored_uid(data):
                            try:
                                sdir = os.path.join(os.path.dirname(os.path.dirname(
                                    os.path.abspath(__file__))), 'data', 'linkmic_samples')
                                os.makedirs(sdir, exist_ok=True)
                                fname = f"{int(lm_now)}_{self.live_id}_{len(data)}.bin"
                                with open(os.path.join(sdir, fname), 'wb') as f:
                                    f.write(data)
                                self.log.info(f"[连麦观测] LinkMessage成员事件已存样本 {fname}")
                            except Exception as se:
                                self.log.debug(f"[连麦观测] 样本落盘失败: {se}")
                    # 旧字节匹配检测已停用(2026-10-22):无 scene 过滤无闸,
                    # 主播连线(scene=1)误报源头;连麦检测统一走 v2(_detect_monitored_linkmic_v2)
        except Exception as e:
            self.log.warning(f"[连麦观测] 异常: {e}")

    def _monitored_uids(self):
        """监控名单 uid 集合（60s 缓存，供样本落盘过滤）。"""
        now = time.time()
        cache = getattr(self, '_mon_uid_cache', None)
        if cache and now - cache[1] < 60:
            return cache[0]
        try:
            from services.behavior_watch import get_config
            cfg = get_config()
            uids = set()
            for u in (cfg.get('users') or []):
                m_uid = str(u.get('id') or '')
                if m_uid.isdigit() and len(m_uid) >= 10:
                    uids.add(m_uid)
        except Exception:
            uids = set()
        self._mon_uid_cache = (uids, now)
        return uids

    def _sample_has_monitored_uid(self, data):
        """样本落盘过滤：仅当消息含监控 uid 字节才保存。"""
        uids = self._monitored_uids()
        if not uids:
            return False
        return any(u.encode() in data for u in uids)

    def _detect_monitored_linkmic_v2(self, payload):
        """连麦检测 v2(2026-10-04):WebcastLinkMessage 结构化解析。

        载体语义(新 proto douyin_pb_new.bizIm.webcast.im_pb2.LinkMessage):
        content oneof —— enter_content.user_id=上麦者 / leave_content.user_id=下麦者;
        心跳(message_type=2,无 content)与开关连线的 create/close 不含用户,天然零误报。
        旧载体 WebcastFansclubMessage 为粉丝团活跃快照(发弹幕即上榜),已停用。"""
        # 首页直播连麦闸(10-19):任一首页账号开播时停检连麦
        try:
            from services.behavior_watch import (home_live_active, get_config,
                append_event, notify_monitored_mic, is_watching_room)
            if home_live_active():
                return
        except Exception:
            pass
        try:
            from douyin_pb_new.bizIm.webcast import im_pb2 as _new_im
            m = _new_im.LinkMessage()
            m.ParseFromString(bytes(payload))
            oneof = m.WhichOneof('content')
            if oneof not in ('enter_content', 'leave_content'):
                return
            cfg = get_config()
            monitored = {}
            for u in (cfg.get('users') or []):
                m_uid = str(u.get('id') or '')
                if m_uid.isdigit() and len(m_uid) >= 10:
                    monitored[m_uid] = u.get('custom_name') or u.get('name') or m_uid
            if not monitored:
                return
            content = getattr(m, oneof)
            # scene 过滤(10-18 定罪):7=邀请/申请类信令(PK邀请/连麦申请,
            # 被邀人未上麦,纯误报源);8=真正落麦。只认 8。
            if oneof == 'enter_content' and m.scene != 8:
                self.log.info(f"[连麦v2] 忽略 scene={m.scene} 的 enter(PK邀请/申请类) uid={content.user_id}")
                return
            uid = str(content.user_id or '')
            if uid not in monitored:
                return
            display = monitored[uid]
            room_label = (getattr(self, 'anchor_name', None) or self.live_id)
            # 排除被监控用户在自己房间(他开播时 common 消息不产生连麦,防御性保留)
            if room_label and (room_label.startswith(display) or display.startswith(room_label)):
                return
            active = self._linkmic_active
            pending = getattr(self, '_linkmic_pending_leave', None)
            if pending is None:
                pending = self._linkmic_pending_leave = {}
            now_ts = time.time()
            # 过期的 pending_leave = 真下麦(延迟确认:切界面/切后台会发假 leave,
            # 120s 内 enter 回归视为同一场连麦不重推;10-04 用户实测场景)
            for k, t0 in list(pending.items()):
                if now_ts - t0 >= 120:
                    pending.pop(k, None)
                    active.discard(k)
                    self._linkmic_miss.pop(k, None)

            # 保活+过期清理(10-24 修复):13:27 陈泽-@黑白 漏检根因=更早一次
            # enter 入 active 后 leave 信令缺失,此后所有 enter 被静默去重。
            # enter 会周期重发(13:27/13:46 实测相隔19分钟),据其刷新时间戳保活;
            # 连麦真结束后 60 分钟无 enter => 判为滞留过期,下次 enter 重新推送
            _seen = getattr(self, '_linkmic_seen_ts', None)
            if _seen is None:
                _seen = self._linkmic_seen_ts = {}
            for k in list(active):
                if now_ts - _seen.get(k, 0) > 3600:
                    active.discard(k)
                    _seen.pop(k, None)
                    self._linkmic_miss.pop(k, None)
            if oneof == 'enter_content':
                if (uid, display) in active:
                    _seen[(uid, display)] = now_ts
                    pending.pop((uid, display), None)
                    return
                if (uid, display) in pending:
                    # 确认期内回归:同一场连麦,恢复 active 不重复推送
                    pending.pop((uid, display), None)
                    active.add((uid, display))
                    _seen[(uid, display)] = now_ts
                    self.log.info(f"[连麦v2] {display}({uid}) 短暂离开后回归 {room_label}")
                    return
                active.add((uid, display))
                _seen[(uid, display)] = now_ts
                self._linkmic_miss.pop((uid, display), None)
                self.log.info(f"[连麦v2] {display}({uid}) 上麦 {room_label}")
                try:
                    if is_watching_room(self.live_id, 'mic'):
                        append_event('mic', display, room_label, '连麦中', True)
                except Exception:
                    pass
                try:
                    notify_monitored_mic(uid, self.live_id, room_label)
                except Exception:
                    pass
            else:  # leave_content:延迟 120s 确认,期间回归不重推
                # 标定观测(10-04):leave_source 语义未知,记录来源值与离开后
                # 麦位列表状态,积累真实场景后可精确区分主动退出/RTC挂起,
                # 届时用信令判定替代 120s 时间窗口
                try:
                    _lu = [str(u.user.id) for u in (content.linked_users or [])]
                    _still = '列表仍含离开者(疑似假离开/RTC挂起)' if uid in _lu else '列表不含离开者(疑似真下麦)'
                    self.log.info(f"[连麦v2观测] leave uid={uid} leave_source={content.leave_source} "                                   f"离开后linked_users({len(_lu)}人,{_still})={_lu[:5]}")
                except Exception:
                    pass
                if (uid, display) in active:
                    self.log.info(f"[连麦v2] {display}({uid}) 离开(120s内回归不重推) {room_label}")
                    pending[(uid, display)] = now_ts
                    self._linkmic_miss.pop((uid, display), None)
                elif (uid, display) in pending:
                    pending[(uid, display)] = now_ts
        except Exception as e:
            self.log.warning(f"[连麦v2] 解析/检测异常: {e}")

    def _detect_monitored_linkmic(self, data, lm_now=None):
        """被监控用户在麦检测（载体：WebcastFansclubMessage 在麦名单快照）。

        FansclubMessage 每 ~5 分钟全量推送本房间粉丝团连麦成员名单，
        成员 id_str 明文可搜（z5=70758374490 在麦期间出现/下麦消失，实测）。
        状态翻转：uid 名单中出现=上麦（记录+提醒），消失=下麦（不记），
        再上麦再触发。跨房间连线时对方主播 uid 也会广播（LinkMessage 载体
        的误报源），但本名单只含本房间粉丝团成员，且被监控用户在自己房间
        开播的场景由下方 anchor 归属排除兜底。"""
        try:
            from services.behavior_watch import get_config, append_event, notify_monitored_mic, is_watching_room
            cfg = get_config()
            monitored = {}
            for u in (cfg.get('users') or []):
                m_uid = str(u.get('id') or '')
                if m_uid.isdigit() and len(m_uid) >= 10:
                    monitored[m_uid] = u.get('custom_name') or u.get('name') or m_uid
            if not monitored:
                return
            room_label = (getattr(self, 'anchor_name', None) or self.live_id)
            hit = set()
            for m_uid, display in monitored.items():
                if m_uid.encode() in data:
                    # 排除主播在自己房间（他出现在自己房间的名单属正常开播）
                    if room_label and (room_label.startswith(display) or display.startswith(room_label)):
                        continue
                    hit.add((m_uid, display))
            # 粘性去抖（09-18）：载体名单会抖动（快照轮换/成员事件变体），
            # uid 连续 3 次缺失才视为下麦，防同一场连麦被反复重复推送
            active = self._linkmic_active
            misses = getattr(self, '_linkmic_miss', {})
            for item in list(active):
                if item in hit:
                    misses.pop(item, None)
                else:
                    misses[item] = misses.get(item, 0) + 1
                    if misses[item] >= 3:
                        active.discard(item)
                        misses.pop(item, None)
            for m_uid, display in sorted(hit - active):
                self.log.info(f"[连麦] {display}({m_uid}) 在 {room_label} 连麦中")
                try:
                    if is_watching_room(self.live_id, 'mic'):
                        append_event('mic', display, room_label, '连麦中', True)
                except Exception:
                    pass
                try:
                    notify_monitored_mic(m_uid, self.live_id, room_label)
                except Exception:
                    pass
                active.add((m_uid, display))
            self._linkmic_miss = misses
            self._linkmic_active = active
        except Exception as e:
            self.log.debug(f"[连麦检测] 异常: {e}")

    def _observe_unknown_method(self, method, payload):
        """未知 WS method 全量采样落盘：每类前 2 条全存，之后 10 分钟续采 1 条。
        用于离线标定消息结构（如「活跃粉丝团数」字段定位）。"""
        try:
            data = bytes(payload)
            now = time.time()
            cnt = self._unknown_obs_last.get('_n_' + method, 0) + 1
            self._unknown_obs_last['_n_' + method] = cnt
            last = self._unknown_obs_last.get(method, 0)
            if cnt > 2 and now - last < 600:
                return
            self._unknown_obs_last[method] = now
            sdir = os.path.join(os.path.dirname(os.path.dirname(
                os.path.abspath(__file__))), 'data', 'linkmic_samples')
            os.makedirs(sdir, exist_ok=True)
            safe = re.sub(r'[^A-Za-z0-9]', '', method)[:40] or 'Unknown'
            fname = f"ws_{safe}_{int(now)}_{self.live_id}_{len(data)}.bin"
            with open(os.path.join(sdir, fname), 'wb') as f:
                f.write(data)
            self.log.info(f"[WS观测] {method} len={len(data)} 已存样本")
        except Exception as e:
            self.log.debug(f"[WS观测] 落盘失败: {e}")

    def _handle_control_message(self, control_msg):
        """处理控制消息（直播状态变化）"""
        if control_msg.status == 3:
            # 直播已结束
            self.log.warning("检测到直播间已结束（收到服务器通知）")

            # 结束当前直播场次
            self._end_current_session(reason="收到服务器直播结束通知")

            # 更新直播间状态
            data_service = self.monitored_room.manager.data_service
            data_service.update_live_room_status(self.live_id, 'stopped')

            # 停止监控
            self.stop()

    def _wsOnClose(self, ws, *args):
        """WebSocket连接关闭"""
        if self._death_ts is None:
            self._death_ts = time.time()
        self.log.warning("WebSocket连接已关闭")
        # 主连接死亡 + 备连接在位 → 请求备连接转正（在备连接线程内回放死亡后的缓冲帧）
        # 注意：不在这里增加计数器，因为可能是临时断线
        # 真正的结束逻辑在 MonitoredRoom 的 _monitor_loop 中处理（检测到未开播时）
        if (not self._promoted and self._standby_enabled
                and self._standby is not None
                and not self.monitored_room.shutdown_event.is_set()):
            try:
                sb_ws = getattr(self._standby, 'ws', None)
                alive = sb_ws is not None and getattr(sb_ws, 'connected', False)
            except Exception:
                alive = False
            if alive:
                self._standby._promote_after = self._death_ts
                self.log.info(f"主连接死亡，备连接开始转正（回放起点 {self._death_ts:.3f}）")
                return
