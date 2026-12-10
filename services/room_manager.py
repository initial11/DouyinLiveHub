"""
多房间管理器
管理所有监控房间的生命周期
"""
import threading
import time
from datetime import datetime
from typing import Dict, Optional

import config
from services.data_service import DataService
from models.database import LiveRoom, get_china_now
from utils.logger import get_logger
from utils import apply_jitter

# 订阅消息通知（开播等事件触发）。api.mini_program 模块提供 notify_event。
# 用 try/except 兜底：模块不存在或导入失败不影响监控主流程。
try:
    from api.mini_program import notify_event
except Exception:
    notify_event = None

logger = get_logger("room_manager")


class MonitoredRoom:
    """单个监控房间实例"""

    def __init__(self, live_id: str, manager, socketio=None):
        """
        初始化监控房间
        :param live_id: 直播间ID（作为唯一标识）
        :param manager: 房间管理器引用
        :param socketio: Socket.IO实例
        """
        self.live_id = live_id
        self.manager = manager
        self.socketio = socketio

        self.fetcher = None  # WebDouyinLiveFetcher实例
        self.thread = None  # 监控线程
        self.shutdown_event = threading.Event()  # 关闭事件
        self.lifecycle_lock = threading.Lock()  # 保护启动/停止生命周期，避免重复启动线程
        self.reconnect_count = 0  # 重连次数
        self.cookie_refresh_requested = False  # Cookie 更新触发的即时重连
        self.last_connect_time = None  # 最后连接时间
        self.offline_check_count = 0  # 连续未开播检测次数（用于判断是否应该结束场次）

        # 本地统计缓存
        self.stats = {
            'current_user_count': 0,
            'total_user_count': 0,
            'total_like_count': 0,
            'like_baseline_total': None,
            'like_last_seen_total': None,
            'total_income': 0,
            'contributor_count': 0
        }
        self.last_stats = {
            'current_user_count': 0,
            'total_user_count': 0
        }

        # 贡献榜和送礼用户缓存
        self.user_contributions = {}
        self.gift_users = set()
        self.combo_gifts = {}

        logger.info(f"创建监控房间实例: live_id={live_id}")

    def start(self):
        """启动监控（在新线程中）"""
        with self.lifecycle_lock:
            if self.thread and self.thread.is_alive():
                logger.warning(f"房间 {self.live_id} 的监控线程已在运行")
                return

            self.shutdown_event.clear()
            self.reconnect_count = 0
            self.thread = threading.Thread(
                target=self._monitor_loop,
                daemon=True,
                name=f"monitor-room-{self.live_id}"
            )
            self.thread.start()
        logger.info(f"启动房间 {self.live_id} 的监控线程")

    def stop(self):
        """停止监控"""
        self.shutdown_event.set()
        if getattr(self, '_status_watch_stop', None):
            self._status_watch_stop.set()

        # 停止 fetcher（如果存在且已启动）
        # 检查 fetcher 是否已初始化并尝试安全停止
        if self.fetcher:
            try:
                # 检查内部 fetcher 是否有 ws 属性（已启动）
                if hasattr(self.fetcher, '_fetcher') and hasattr(self.fetcher._fetcher, 'ws'):
                    self.fetcher.stop()
                else:
                    logger.debug(f"[{self.live_id}] Fetcher 未启动，跳过停止操作")
            except Exception as e:
                logger.debug(f"[{self.live_id}] 停止 fetcher 时出错（已忽略）: {e}")

        if self._has_been_replaced():
            logger.info(f"房间 {self.live_id} 已重新启动，跳过旧实例停止状态写入")
            return

        # 用户手动停止时，先快速释放接口响应；直播场次是否结束由后台检查。
        self._schedule_manual_stop_session_check()
        self.manager.data_service.update_live_room(
            self.live_id,
            auto_reconnect=False
        )
        self.manager.data_service.update_live_room_status(
            self.live_id,
            'stopped',
            '用户手动停止'
        )
        self.manager.data_service.log_system_event(
            self.live_id,
            'disconnect',
            '用户手动停止监控',
            anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None
        )
        logger.info(f"房间 {self.live_id} 已停止监控")

    def _has_been_replaced(self) -> bool:
        """判断当前实例是否已被一次新的启动替换。"""
        active_room = self.manager.active_rooms.get(self.live_id)
        return active_room is not None and active_room is not self

    def _schedule_manual_stop_session_check(self):
        """异步检查手动停止时是否需要结束直播场次。"""
        thread = threading.Thread(
            target=self._check_manual_stop_session,
            daemon=True,
            name=f"manual-stop-session-check-{self.live_id}"
        )
        thread.start()

    def _check_manual_stop_session(self):
        """手动停止后的场次收尾检查，避免阻塞停止接口。"""
        try:
            current_session = self.manager.data_service.get_current_live_session(self.live_id)
            if current_session and current_session.status == 'live':
                if self._has_been_replaced():
                    logger.info(f"[{self.live_id}] 已重新启动，跳过手动停止后的场次检查")
                    return

                # 创建临时 fetcher 检测主播是否还在直播
                from crawler import DouyinLiveWebFetcher
                temp_fetcher = DouyinLiveWebFetcher(self.live_id)
                is_live = temp_fetcher.get_room_status()
                try:
                    temp_fetcher.session.close()
                except Exception:
                    pass

                if self._has_been_replaced():
                    logger.info(f"[{self.live_id}] 已重新启动，跳过手动停止后的场次结束")
                    return

                if is_live is True:
                    # 主播还在直播，保留场次不结束
                    logger.info(f"[{self.live_id}] 主播还在直播，保留场次: session_id={current_session.id}")
                elif is_live is False:
                    # 主播已下播，结束场次
                    logger.info(f"[{self.live_id}] 主播已下播，结束场次: session_id={current_session.id}")
                    # 下播粉丝数：用于计算本场新增粉丝
                    try:
                        from services.anchor_info import get_anchor_follower_count
                        _fol = get_anchor_follower_count(self.live_id)
                        if _fol:
                            self.manager.data_service.update_session_follower_end(current_session.id, _fol)
                    except Exception as _e:
                        logger.warning(f"[{self.live_id}] 获取下播粉丝数失败: {_e}")
                    try:
                        from services.behavior_watch import flush_session_gifts, flush_session_chats
                        flush_session_gifts(self.live_id, current_session.id, self.anchor_name if hasattr(self, 'anchor_name') else '')
                        flush_session_chats(self.live_id, current_session.id, self.anchor_name if hasattr(self, 'anchor_name') else '')
                    except Exception as _e:
                        logger.warning(f"[{self.live_id}] 检测总结失败: {_e}")
                    self.manager.data_service.end_live_session(
                        current_session.id,
                        peak_viewer_count=current_session.peak_viewer_count
                    )
                else:
                    logger.info(f"[{self.live_id}] 无法确认主播是否下播，保留场次: session_id={current_session.id}")
        except Exception as e:
            logger.error(f"检测直播状态时出错: {e}")

    def _live_status_watch(self, stop_event):
        """直播中并行接口巡检：每25秒用enter接口确认在线状态，
        连续两次False即确认下播，立即结束场次并停WS，防止依赖WS静默超时导致检测滞后"""
        while not stop_event.is_set() and not self.shutdown_event.is_set():
            if stop_event.wait(25):
                return
            try:
                is_live = self.fetcher.get_room_status()
                if is_live is False:
                    stop_event.wait(3)
                    if stop_event.is_set():
                        return
                    if self.fetcher.get_room_status() is False:
                        logger.info(f"[{self.live_id}] 接口确认已下播（并行巡检），结束场次")
                        try:
                            self.check_and_end_session_if_offline('接口确认已下播')
                        except Exception as e:
                            logger.warning(f"[{self.live_id}] 并行巡检结束场次异常: {e}")
                        try:
                            self.fetcher.stop()
                        except Exception:
                            pass
                        return
            except Exception as e:
                logger.warning(f"[{self.live_id}] 状态巡检异常: {e}")

    def _monitor_loop(self):
        """监控循环（支持自动重连）"""
        from ws_handlers.handlers import WebDouyinLiveFetcher

        try:
            while not self.shutdown_event.is_set():
                try:
                    # 创建新的fetcher实例
                    self.fetcher = WebDouyinLiveFetcher(
                        self.live_id,
                        self.manager.data_service,
                        self.socketio,
                        self
                    )
                    # 备连接热切换：WS_STANDBY_LIVE_IDS 中的房间启用
                    try:
                        self.fetcher.set_standby_enabled(
                            self.live_id in config.WS_STANDBY_LIVE_IDS)
                    except Exception as e:
                        logger.warning(f"房间 {self.live_id} 备连接开关设置失败: {e}")

                    # 记录连接时间
                    self.last_connect_time = get_china_now()
                    self.manager.data_service.update_live_room(
                        self.live_id,
                        last_connect_time=self.last_connect_time
                    )

                    # 获取房间状态，只有在直播时才继续连接
                    is_live = self.fetcher.get_room_status()

                    # 在耗时操作后再次检查停止信号，防止覆盖 stop() 写入的状态
                    if self.shutdown_event.is_set():
                        break

                    if not is_live:
                        logger.info(f"房间 {self.live_id} 当前未开播")
                        # None 表示状态请求失败，不作为下播证据。
                        if is_live is False:
                            self.check_and_end_session_if_offline("检测到主播未开播")

                        # 根据返回值区分：None=请求失败，False=确认未开播
                        if is_live is None:
                            error_msg = (
                                getattr(self.fetcher, "status_error_message", None)
                                or "直播间状态检测失败，等待重试..."
                            )
                        else:
                            error_msg = '主播未开播，等待开播中...'

                        # 更新状态为等待
                        self.manager.data_service.update_live_room_status(
                            self.live_id,
                            'offline',
                            error_msg
                        )
                        self.manager.data_service.log_system_event(
                            self.live_id,
                            'not_live',
                            '检测到主播未开播，进入轮询模式',
                            anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None
                        )

                        # 进入轮询模式，等待主播开播
                        logger.info(f"房间 {self.live_id} 进入轮询模式，等待主播开播")
                        if self._poll_room_status():
                            # 检测到开播，重置重连次数并继续
                            self.reconnect_count = 0
                            self.manager.data_service.update_live_room_reconnect(self.live_id, 0)
                            continue
                        else:
                            # 被手动停止
                            logger.info(f"房间 {self.live_id} 轮询被手动停止，退出监控")
                            break
                    else:
                        if self.shutdown_event.is_set():
                            break

                        # 更新状态为监控中
                        self.manager.data_service.update_live_room_status(
                            self.live_id,
                            'monitoring'
                        )
                        self.manager.data_service.log_system_event(
                            self.live_id,
                            'connect',
                            f'开始监控直播间 {self.live_id}',
                            anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None
                        )

                        if self.shutdown_event.is_set():
                            break

                        # 启动WebSocket连接（阻塞直到断开）
                        # 并行接口巡检：防止WS静默期下播检测滞后
                        self._status_watch_stop = threading.Event()
                        threading.Thread(target=self._live_status_watch,
                                         args=(self._status_watch_stop,),
                                         daemon=True).start()
                        try:
                            self.fetcher.start()
                        finally:
                            # start() 抛异常时也必须 set：否则旧巡检线程泄漏，
                            # 且其 False 判定会 stop 的是新一代 fetcher（误杀健康连接）
                            self._status_watch_stop.set()

                        # 备连接热切换：主连接死亡时若备连接转正成功，
                        # 等待转正连接关闭（业务由备连接线程处理，零断档），再走常规循环
                        if self.fetcher.wait_promoted(timeout=15):
                            logger.info(f"房间 {self.live_id} 备连接已接管业务，等待转正连接关闭")
                            self.reconnect_count = 0
                            self.manager.data_service.update_live_room_reconnect(self.live_id, 0)
                            while not self.shutdown_event.is_set():
                                if self.fetcher.wait_promoted_closed(timeout=10):
                                    logger.info(f"房间 {self.live_id} 转正连接已关闭，进入常规重连")
                                    break
                        # 新建 fetcher 前关闭旧 wrapper 的备连接，防连接泄漏
                        try:
                            self.fetcher.stop_standby()
                        except Exception:
                            pass

                except Exception as e:
                    # 如果是停止信号导致的异常，直接退出
                    if self.shutdown_event.is_set():
                        break

                    logger.error(f"房间 {self.live_id} 监控出错: {e}")

                    # 记录错误
                    self.manager.data_service.update_live_room_status(
                        self.live_id,
                        'error',
                        str(e)
                    )
                    self.manager.data_service.log_system_event(
                        self.live_id,
                        'error',
                        f'监控出错: {str(e)}',
                        {'error': str(e)},
                        anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None
                    )

                # 检查是否应该重连（仅在已连接的情况下）
                if self.shutdown_event.is_set():
                    logger.info(f"房间 {self.live_id} 收到停止信号，退出监控循环")
                    break

                try:
                    # 只有在之前成功连接过的情况下才考虑重连
                    # （避免在未开播时无限重试）
                    if self.should_reconnect() and self.last_connect_time:
                        self.reconnect_count += 1
                        self.manager.data_service.update_live_room_reconnect(
                            self.live_id,
                            self.reconnect_count
                        )
                        self.manager.data_service.log_system_event(
                            self.live_id,
                            'reconnect',
                            f'准备第 {self.reconnect_count} 次重连',
                            anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None
                        )
                        logger.info(f"房间 {self.live_id} 准备第 {self.reconnect_count} 次重连")
                        if self.cookie_refresh_requested:
                            self.cookie_refresh_requested = False
                        else:
                            time.sleep(config.MONITOR_RECONNECT_DELAY)
                    else:
                        # 检查是否应该进入轮询模式（仅当开启自动重连时）
                        room = self.manager.data_service.get_live_room(self.live_id)
                        if room and room.auto_reconnect:
                            logger.info(f"房间 {self.live_id} 达到最大重连次数，进入等待开播状态")
                            self.manager.data_service.update_live_room_status(
                                self.live_id,
                                'waiting',
                                '等待主播开播'
                            )
                            self.manager.data_service.log_system_event(
                                self.live_id,
                                'waiting',
                                '达到最大重连次数，开始轮询直播状态',
                                anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None
                            )
                            # 进入轮询模式
                            if self._poll_room_status():
                                # 检测到开播，重置重连次数并继续循环
                                self.reconnect_count = 0
                                self.manager.data_service.update_live_room_reconnect(self.live_id, 0)
                                logger.info(f"房间 {self.live_id} 检测到开播，准备重新连接")
                                continue
                            else:
                                # 轮询被中断（shutdown_event被设置）
                                break
                        else:
                            logger.info(f"房间 {self.live_id} 达到最大重连次数且未开启自动重连，退出监控循环")
                            # 结束当前直播场次（如果存在）
                            self.end_current_session(reason="达到最大重连次数且未开启自动重连")
                            self.manager.data_service.update_live_room_status(
                                self.live_id,
                                'stopped',
                                '达到最大重连次数'
                            )
                            break
                except Exception as e:
                    logger.error(f"房间 {self.live_id} 重连逻辑出错: {e}")
                    # 重连逻辑异常时直接进入轮询模式，避免线程退出
                    try:
                        self.manager.data_service.update_live_room_status(
                            self.live_id,
                            'waiting',
                            f'重连出错，进入轮询: {str(e)}'
                        )
                    except Exception:
                        pass
                    if self._poll_room_status():
                        self.reconnect_count = 0
                        continue
                    else:
                        break
        finally:
            # 线程退出时确保状态正确，防止竞争条件导致状态残留
            if self.shutdown_event.is_set() and not self._has_been_replaced():
                self.manager.data_service.update_live_room_status(
                    self.live_id,
                    'stopped',
                    '监控已停止'
                )
            logger.info(f"房间 {self.live_id} 监控线程已退出")

    # 开播通知去重：同房间 2 分钟内不重复推送
    _last_live_notify = {}

    def _notify_subscribers(self, etype: str, detail: str = "", title=None):
        """订阅消息通知入口（开播/连麦/人脸/弹幕/礼物等事件）。任何异常都不影响监控。"""
        if notify_event is None:
            return
        # 开播去重(10-23):距最近一次下播<120s 的重开视为同一场闪断,不重复推送
        if etype == 'live':
            try:
                if self.manager.data_service.recently_ended(self.live_id, 120):
                    logger.info(f'房间 {self.live_id} 距上次下播不足2分钟,跳过开播推送')
                    return False
            except Exception:
                pass
        try:
            anchor_name = getattr(self, 'anchor_name', None)
            room = self.manager.data_service.get_live_room(self.live_id)
            if room and getattr(room, 'anchor_name', None):
                anchor_name = room.anchor_name
            # 开播通知带真实直播主题。开播推送发生在正式 fetcher 创建之前
            # （self.fetcher 尚为 None），标题必须由调用方从检测实例传入；
            # 正式 fetcher 存在时（重连等场景）才作 fallback
            title = title or None
            if etype == 'live' and not title and self.fetcher:
                try:
                    title = self.fetcher.get_room_title()
                except Exception:
                    title = None
            notify_event(
                etype,
                streamer_name=anchor_name or self.live_id,
                streamer_id=self.live_id,
                detail=detail,
                title=title,
                # 开播通知的时间字段显示检测命中时刻（带秒），与场次记录口径一致
                event_time=getattr(self, 'detected_live_at', None) if etype == 'live' else None,
            )
        except Exception as e:
            logger.debug(f"[{self.live_id}] 订阅通知触发失败({etype}): {e}")

    def _poll_room_status(self) -> bool:
        """
        轮询直播间状态，等待主播开播（无限轮询直到开播或手动停止）
        :return: True 表示检测到开播，False 表示被手动停止
        """
        from crawler import DouyinLiveWebFetcher

        logger.info(f"房间 {self.live_id} 开始轮询直播状态（等待主播开播）")

        poll_count = 0
        # enter 复活（2026-09-05，全新 ttwid 裸调方案）后重新加入检测热路径：
        # enter 是跨场次权威源（web_rid 永不轮换，新场次开播即返回新场次号），
        # 与 reflow 同场次快检互补。每周期都查（请求已验证可持续，200-500ms）
        ENTER_CONFIRM_EVERY = 1
        # 直播间页面权威检测节流：页面通道对「同房间高频抓取」下发 6KB
        # 验证码页（per-room 降级，实测 ~1 次/秒 持续抓 5 分钟即触发，
        # 触发后数小时不恢复）。enter 复活后页面仅剩兜底价值，保持 5min/房间。
        PAGE_CHECK_INTERVAL = 300          # 单房间页面检测最小间隔（秒）
        _last_page_check_ts = 0.0

        # 复用同一个 fetcher，缓存 room_id / ttwid，避免每次轮询都重新解析（机房 IP 下会触发限流）
        temp_fetcher = DouyinLiveWebFetcher(self.live_id)
        # 检测命中时刻：开播记录显示「检测到开播」的时间（早于 WS 建立，与竞品口径一致）
        self.detected_live_at = None
        # 轮询确认走单次 enter 尝试：3 次重试在限流期会阻塞单周期 15-25s，
        # 拖慢快检/权威检测节奏；漏检由这两层兜底，无需在这里死磕
        temp_fetcher._ENTER_API_MAX_RETRIES = 1

        while not self.shutdown_event.is_set():
            is_live = None
            try:
                # 1) reflow 快检：同一场次内秒级发现（免 Cookie 裸请求，亚秒级响应）。
                #    注意它钉在缓存 room_id 上——抖音每场直播换 room_id，跨场次检测不可依赖它
                reflow_first = temp_fetcher._reflow_is_live()
                if reflow_first is True:
                    logger.info(f"房间 {self.live_id} reflow 快检命中开播")
                    self.detected_live_at = datetime.now()
                    try:
                        self.manager.data_service.log_system_event(
                            self.live_id, 'detected', '检测命中开播',
                            anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None)
                    except Exception:
                        pass
                    self.manager.data_service.update_live_room_status(
                        self.live_id, 'offline', '检测到开播，准备连接...'
                    )
                    # 防重复开播推送：已有进行中场次（如重连耗尽后轮询重检命中
                    # 同一场）只连不推（2026-09-17 隧道断致重复推送事故）
                    try:
                        _open_sess = self.manager.data_service.get_current_live_session(self.live_id)
                    except Exception:
                        _open_sess = None
                    if _open_sess is not None:
                        logger.info(f'房间 {self.live_id} 已有进行中场次(id={getattr(_open_sess, "id", "?")})，跳过重复开播推送')
                    else:
                        import time as _t
                        _last = MonitoredRoom._last_live_notify.get(self.live_id, 0)
                        if _t.time() - _last < 120:
                            logger.info(f'房间 {self.live_id} 距上次开播通知不足2分钟，跳过')
                        else:
                            MonitoredRoom._last_live_notify[self.live_id] = _t.time()
                            self._notify_subscribers('live', '主播开播了，快来看看', title=getattr(temp_fetcher, 'last_room_title', None))
                    return True

                # 2) 直播间页面权威检测（低频兜底）：页面 status_str 跨场次权威
                #    （web_rid 永不轮换，页面随新场次自动更新 roomId），且免 Cookie
                #    免签名。但页面通道对同房间高频抓取会下发验证码页（per-room
                #    降级数小时），因此只在两种情况打页面：
                #    a) 距上次页面检测超过 PAGE_CHECK_INTERVAL 的例行兜底
                #    b) reflow 快检失联（None，场次号失效的信号）——这正是跨场次
                #       场景（主播换了场次号重新开播），需要页面立即给出新场次号
                profile_rid = None
                now_ts = time.time()
                need_page = (
                    now_ts - _last_page_check_ts >= PAGE_CHECK_INTERVAL
                    or reflow_first is None
                )
                if need_page:
                    _last_page_check_ts = now_ts
                    profile_rid = temp_fetcher.check_live_page()
                    if profile_rid:
                        logger.info(f"房间 {self.live_id} 直播间页面权威检测命中开播（room_id={profile_rid}）")
                        self.detected_live_at = self.detected_live_at or datetime.now()
                        try:
                            self.manager.data_service.log_system_event(
                                self.live_id, 'detected', '检测命中开播',
                                anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None)
                        except Exception:
                            pass
                        self.manager.data_service.update_live_room_status(
                            self.live_id, 'offline', '检测到开播，准备连接...'
                        )
                        # 防重复开播推送：已有进行中场次（如重连耗尽后轮询重检命中
                        # 同一场）只连不推（2026-09-17 隧道断致重复推送事故）
                        try:
                            _open_sess = self.manager.data_service.get_current_live_session(self.live_id)
                        except Exception:
                            _open_sess = None
                        if _open_sess is not None:
                            logger.info(f'房间 {self.live_id} 已有进行中场次(id={getattr(_open_sess, "id", "?")})，跳过重复开播推送')
                        else:
                            import time as _t
                            _last = MonitoredRoom._last_live_notify.get(self.live_id, 0)
                            if _t.time() - _last < 120:
                                logger.info(f'房间 {self.live_id} 距上次开播通知不足2分钟，跳过')
                            else:
                                MonitoredRoom._last_live_notify[self.live_id] = _t.time()
                                self._notify_subscribers('live', '主播开播了，快来看看', title=getattr(temp_fetcher, 'last_room_title', None))
                        return True

                # enter 权威检测（每周期）：reflow/页面都说未开播后，用 enter
                # （全新 ttwid 裸调，跨场次权威）最终确认。实测 200-500ms 稳定
                # 返回，每房间每 2-3 秒一次完全可持续；避免的唯一坑是它自身的
                # 重试——确认路径单次尝试即可，漏了下一周期 2s 后再来
                if reflow_first is False or profile_rid is False:
                    is_live = None
                    try:
                        temp_fetcher._ENTER_API_MAX_RETRIES = 1
                        enter_data = temp_fetcher._fetch_room_info_from_enter_api()
                        if enter_data is not None:
                            # room_status: 0=直播中, 2=已结束（接口原语义）
                            is_live = (enter_data.get('room_status') == 0)
                    except Exception:
                        is_live = None

                    if is_live:
                        # enter 响应 data[0].title —— 推送主题用（与 get_room_status 缓存同源）
                        try:
                            _rooms = enter_data.get('data')
                            _t = str(((_rooms[0] if isinstance(_rooms, list) and _rooms else {}) or {}).get('title') or '').strip()
                            if _t:
                                temp_fetcher.last_room_title = _t
                        except Exception:
                            pass
                        logger.info(f"房间 {self.live_id} enter 权威检测命中开播")
                        self.detected_live_at = self.detected_live_at or datetime.now()
                        try:
                            self.manager.data_service.log_system_event(
                                self.live_id, 'detected', '检测命中开播',
                                anchor_name=self.anchor_name if hasattr(self, 'anchor_name') else None)
                        except Exception:
                            pass
                        self.manager.data_service.update_live_room_status(
                            self.live_id, 'offline', '检测到开播，准备连接...'
                        )
                        # 防重复开播推送：已有进行中场次（如重连耗尽后轮询重检命中
                        # 同一场）只连不推（2026-09-17 隧道断致重复推送事故）
                        try:
                            _open_sess = self.manager.data_service.get_current_live_session(self.live_id)
                        except Exception:
                            _open_sess = None
                        if _open_sess is not None:
                            logger.info(f'房间 {self.live_id} 已有进行中场次(id={getattr(_open_sess, "id", "?")})，跳过重复开播推送')
                        else:
                            import time as _t
                            _last = MonitoredRoom._last_live_notify.get(self.live_id, 0)
                            if _t.time() - _last < 120:
                                logger.info(f'房间 {self.live_id} 距上次开播通知不足2分钟，跳过')
                            else:
                                MonitoredRoom._last_live_notify[self.live_id] = _t.time()
                                self._notify_subscribers('live', '主播开播了，快来看看', title=getattr(temp_fetcher, 'last_room_title', None))
                        return True
                    elif is_live is False:
                        # 双权威源一致确认未开播：跳过后续，直接进入下一轮询
                        has_session = False
                        try:
                            has_session = self.manager.data_service.get_current_live_session(self.live_id) is not None
                        except Exception:
                            has_session = False
                        if has_session:
                            self.check_and_end_session_if_offline("reflow/enter 确认未开播")
                        poll_count += 1
                        self.manager.data_service.update_live_room_status(
                            self.live_id,
                            'offline',
                            '主播未开播，等待开播中...'
                        )
                        logger.debug(f"房间 {self.live_id} 未开播，快检继续... (第{poll_count}次)")
                    else:
                        # enter 失联（None，罕见）：下一轮 2s 快速重试
                        poll_count += 1
                        self.manager.data_service.update_live_room_status(
                            self.live_id,
                            'offline',
                            '直播间状态检测失败，等待重试...'
                        )
                        logger.debug(f"房间 {self.live_id} 状态检测失败，继续等待... (第{poll_count}次检测)")

            except Exception as e:
                logger.debug(f"房间 {self.live_id} 轮询状态时出错: {e}")

            # 等待后再次检测：查询失败(None)用 2s 快速重试（限流恢复后尽快看到开播）；
            # 正常结果固定配置间隔——开播检测路径不应用抖动，降低平均检测延迟
            poll_interval = 2 if is_live is None else max(1, config.MONITOR_STATUS_POLL_INTERVAL)
            for _ in range(poll_interval):
                if self.shutdown_event.is_set():
                    logger.info(f"房间 {self.live_id} 轮询被手动停止")
                    return False
                time.sleep(1)

        # 被手动停止
        logger.info(f"房间 {self.live_id} 轮询被手动停止")
        return False

    def should_reconnect(self) -> bool:
        """判断是否应该重连"""
        # 从数据库获取房间配置
        room = self.manager.data_service.get_live_room(self.live_id)
        if not room:
            return False

        if not room.auto_reconnect:
            return False

        if self.reconnect_count >= config.MONITOR_MAX_RETRIES:
            return False

        return True

    def get_stats(self) -> Dict:
        """获取统计信息"""
        return self.stats.copy()

    def end_current_session(self, reason: str = "监控停止"):
        """
        结束当前直播场次（如果存在）
        :param reason: 结束原因
        :return: 是否成功结束场次
        """
        # 优先使用 fetcher 的方法（如果存在且有活跃场次）
        if self.fetcher and getattr(self.fetcher, 'current_session_id', None):
            return self.fetcher._end_current_session(reason=reason)

        # 如果没有 fetcher，使用 data_service 直接结束场次
        data_service = self.manager.data_service
        current_session = data_service.get_current_live_session(self.live_id)
        if current_session:
            session_id = current_session.id
            # 下播粉丝数：用于计算本场新增粉丝
            try:
                from services.anchor_info import get_anchor_follower_count
                _fol = get_anchor_follower_count(self.live_id)
                if _fol:
                    data_service.update_session_follower_end(session_id, _fol)
            except Exception as _e:
                logger.warning(f"[{self.live_id}] 获取下播粉丝数失败: {_e}")
            success = data_service.end_live_session(session_id)
            if success:
                logger.info(f"[{self.live_id}] 结束直播场次: session_id={session_id}, 原因={reason}")

                # 重新查询获取最新的场次数据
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

                        # 推送状态更新给前端
                        if self.socketio:
                            # 获取最新房间状态
                            room = self.manager.data_service.get_live_room(self.live_id)
                            room_status = room.status if room else None
                            room_error_message = room.error_message if room else None

                            self.socketio.emit(f'room_{self.live_id}_stats', {
                                'room_status': room_status,  # 新增：监控状态
                                'room_error_message': room_error_message,
                                'current_user_count': self.stats['current_user_count'],
                                'total_user_count': self.stats['total_user_count'],
                                'total_like_count': self.stats.get('total_like_count', 0),
                                'total_income': self.stats['total_income'],
                                'contributor_count': self.stats['contributor_count'],
                                'contributor_info': [],
                                'like_rank_list': [],
                                'current_session': current_session_data
                            }, room=f'room_{self.live_id}')
                            logger.info(f"[{self.live_id}] 推送直播结束状态更新: session_id={session.id}, status={session.status}")
                finally:
                    db_session.close()
                return True
            else:
                logger.warning(f"[{self.live_id}] 结束直播场次失败: session_id={session_id}")
        return False

    def reset_offline_counter(self):
        """重置未开播检测计数器（当成功连接时调用）"""
        if self.offline_check_count > 0:
            logger.debug(f"[{self.live_id}] 重置未开播检测计数器: {self.offline_check_count} -> 0")
            self.offline_check_count = 0

    def check_and_end_session_if_offline(self, reason: str = "检测到未开播"):
        """
        检查是否应该结束直播场次
        连续多次确认未开播后结束场次，避免短暂状态误判把同一场直播拆成多场
        :param reason: 未开播的原因
        :return: 是否结束了场次
        """
        offline_threshold = max(1, config.MONITOR_OFFLINE_END_THRESHOLD)

        self.offline_check_count += 1
        logger.debug(f"[{self.live_id}] 检测到未开播，计数器: {self.offline_check_count}/{offline_threshold}，原因={reason}")

        if self.offline_check_count >= offline_threshold:
            logger.info(f"[{self.live_id}] 连续{offline_threshold}次检测到未开播，结束直播场次")
            return self.end_current_session(reason=f"连续{offline_threshold}次未开播: {reason}")
        return False

    def update_contribution(self, user_id: str, user_name: str, gift_value: float = 0,
                           gift_count: int = 0, chat_count: int = 0, like_count: int = 0,
                           user_avatar: str = None,
                           gender: int = None, follower_count: int = None,
                           following_count: int = None, age_range: int = None,
                           fans_club_level: int = None, user_level: int = None,
                           honor_icon: str = None, user_sec_uid: str = None):
        """更新用户贡献"""
        if user_id not in self.user_contributions:
            self.user_contributions[user_id] = {
                'user_name': user_name,
                'score': 0,
                'avatar': user_avatar,
                'gift_count': 0,
                'like_count': 0,
                'fans_club_level': fans_club_level or 0,
                'user_level': user_level or 0,
                'honor_icon': honor_icon or None,
                'user_sec_uid': user_sec_uid or None
            }
            logger.debug(f"[新贡献用户] {user_id}={user_name}, avatar={user_avatar}, gift_value={gift_value}")
        else:
            old_name = self.user_contributions[user_id]['user_name']
            old_avatar = self.user_contributions[user_id].get('avatar')
            # 如果已有记录，更新用户名和头像（可能发生变化）
            self.user_contributions[user_id]['user_name'] = user_name
            if user_avatar:
                self.user_contributions[user_id]['avatar'] = user_avatar
            if fans_club_level and fans_club_level > 0:
                self.user_contributions[user_id]['fans_club_level'] = fans_club_level
            if user_level and user_level > 0:
                self.user_contributions[user_id]['user_level'] = user_level
            if honor_icon:
                self.user_contributions[user_id]['honor_icon'] = honor_icon
            if user_sec_uid:
                self.user_contributions[user_id]['user_sec_uid'] = user_sec_uid
            if old_name != user_name or old_avatar != user_avatar:
                logger.debug(f"[更新用户信息] {user_id}: {old_name} -> {user_name}, avatar: {old_avatar} -> {user_avatar}")

        self.user_contributions[user_id]['score'] += gift_value
        self.user_contributions[user_id]['gift_count'] = self.user_contributions[user_id].get('gift_count', 0) + gift_count
        self.user_contributions[user_id]['like_count'] = self.user_contributions[user_id].get('like_count', 0) + like_count
        logger.debug(f"[更新贡献] {user_id}={user_name}, score={self.user_contributions[user_id]['score']}, gift_count={self.user_contributions[user_id]['gift_count']}")

        # 同步到数据库
        self.manager.data_service.update_user_contribution(
            self.live_id,
            self.anchor_name if hasattr(self, 'anchor_name') else None,
            user_id,
            user_name,
            gift_value=gift_value,
            gift_count=gift_count,
            chat_count=chat_count,
            like_count=like_count,
            user_avatar=user_avatar,
            gender=gender,
            follower_count=follower_count,
            following_count=following_count,
            age_range=age_range,
            fans_club_level=fans_club_level,
            user_level=user_level,
            honor_icon=honor_icon,
            user_sec_uid=user_sec_uid
        )

    def get_contribution_rank(self, limit: int = 100) -> list:
        """获取贡献排行榜（只显示送过礼物的用户）"""
        rank_list = sorted(
            [
                {
                    'user_id': k,
                    'user': v['user_name'],
                    'score': v['score'],
                    'avatar': v['avatar'],
                    'like_count': v.get('like_count', 0),
                    'fans_club_level': v.get('fans_club_level', 0),
                    'user_level': v.get('user_level', 0)
                }
                for k, v in self.user_contributions.items()
                if v['score'] > 0  # 只包含贡献值大于0的用户（送过礼物的）
            ],
            key=lambda x: x['score'],
            reverse=True
        )[:limit]

        for i, item in enumerate(rank_list):
            item['rank'] = i + 1

        # 记录贡献榜数据用于调试
        if rank_list:
            top_5 = [{'rank': r['rank'], 'user_id': r['user_id'], 'user': r['user'], 'score': r['score']} for r in rank_list[:5]]
            logger.debug(f"[贡献榜TOP5] {top_5}")

        return rank_list

    def get_like_rank(self, limit: int = 100) -> list:
        """获取本场点赞排行榜（只显示有点赞行为的用户）"""
        rank_list = sorted(
            [
                {
                    'user_id': k,
                    'user': v['user_name'],
                    'like_count': v.get('like_count', 0),
                    'avatar': v.get('avatar'),
                    'fans_club_level': v.get('fans_club_level', 0),
                    'user_level': v.get('user_level', 0)
                }
                for k, v in self.user_contributions.items()
                if v.get('like_count', 0) > 0
            ],
            key=lambda x: x['like_count'],
            reverse=True
        )[:limit]

        for i, item in enumerate(rank_list):
            item['rank'] = i + 1

        return rank_list


class RoomManager:
    """管理所有监控房间的生命周期"""

    def __init__(self, data_service: DataService, socketio=None):
        """
        初始化房间管理器
        :param data_service: 数据服务实例
        :param socketio: Socket.IO实例
        """
        self.data_service = data_service
        self.socketio = socketio
        self.active_rooms: Dict[str, MonitoredRoom] = {}  # live_id -> MonitoredRoom
        self.lock = threading.Lock()

        # 启动时清理状态不一致的房间
        self._cleanup_stale_statuses()

        # 启动时清理旧的未结束场次
        self._cleanup_stale_live_sessions()

        logger.info("房间管理器初始化完成")

    def _cleanup_stale_statuses(self):
        """
        清理状态不一致的房间
        当应用被强制退出后，数据库中的状态可能仍为 monitoring
        需要重置这些房间的状态为 stopped
        """
        try:
            # 获取所有状态为 monitoring 的房间
            monitoring_rooms = self.data_service.list_live_rooms(status='monitoring')

            for room in monitoring_rooms:
                # 如果房间不在活跃列表中，说明实际没有在监控
                if room.live_id not in self.active_rooms:
                    logger.warning(f"房间 {room.live_id} 状态为 monitoring 但实际未监控，重置状态")
                    self.data_service.update_live_room_status(
                        room.live_id,
                        'stopped',
                        '应用重启后状态重置'
                    )
                    self.data_service.log_system_event(
                        room.live_id,
                        'status_reset',
                        '应用重启：检测到状态不一致，已重置为 stopped',
                        anchor_name=room.anchor_name
                    )
        except Exception as e:
            logger.error(f"清理状态失败: {e}")

    def _cleanup_stale_live_sessions(self):
        """
        清理旧的未结束直播场次
        当应用被强制退出后，数据库中可能仍有 status='live' 的场次
        需要将这些旧场次标记为 'ended'
        """
        try:
            count = self.data_service.cleanup_stale_live_sessions(stale_threshold_hours=24)
            if count > 0:
                logger.info(f"清理了 {count} 个未结束的直播场次")
        except Exception as e:
            logger.error(f"清理未结束场次失败: {e}")

    def add_room(self, live_id: str, monitor_type: str = '24h', auto_reconnect: bool = True) -> Optional[str]:
        """
        添加监控房间
        :param live_id: 直播间ID
        :param monitor_type: 监控类型 (默认为 24h，参数保留以兼容旧版)
        :param auto_reconnect: 是否自动重连 (默认为 True，参数保留以兼容旧版)
        :return: 直播间ID，失败返回None
        """
        with self.lock:
            # 检查是否已存在
            existing_room = self.data_service.get_live_room(live_id)
            if existing_room:
                if existing_room.archived_at or existing_room.status == 'archived':
                    self.data_service.restore_live_room(live_id)
                    logger.info(f"直播间 {live_id} 已从历史数据恢复到主页")
                if existing_room.live_id in self.active_rooms:
                    logger.warning(f"直播间 {live_id} 已在监控中")
                    return None
            else:
                # 创建新房间记录
                self.data_service.create_live_room(
                    live_id=live_id,
                    anchor_name=live_id,  # 初始使用 live_id 作为占位符，后续会更新
                    monitor_type=monitor_type,
                    auto_reconnect=auto_reconnect,
                    status='stopped'
                )

            # 创建MonitoredRoom实例
            monitored_room = MonitoredRoom(
                live_id=live_id,
                manager=self,
                socketio=self.socketio
            )

            self.active_rooms[live_id] = monitored_room
            logger.info(f"添加监控房间: live_id={live_id}")

            # 后台补全主播信息（昵称/头像，资料接口）：未开播的新房间不会触发 WS 连接，
            # on_open 的主播信息更新要等开播才执行，头像必须在这里填充；
            # 恢复归档房间时同样刷新一次，顺带同步最新头像
            def _fill_anchor_info(lid):
                try:
                    from services.anchor_info import _fetch_anchor_profile
                    profile = _fetch_anchor_profile(lid)
                    if profile:
                        updates = {}
                        if profile.get('nickname'):
                            updates['anchor_name'] = profile['nickname']
                        if profile.get('avatar'):
                            updates['avatar_url'] = profile['avatar']
                        if updates:
                            self.data_service.update_live_room(lid, **updates)
                            logger.info(
                                f"[{lid}] 已补全主播信息: {profile.get('nickname') or ''} "
                                f"头像={'已获取' if profile.get('avatar') else '缺失'}"
                            )
                except Exception as e:
                    logger.warning(f"[{lid}] 补全主播信息失败: {e}")

            threading.Thread(target=_fill_anchor_info, args=(live_id,),
                             daemon=True, name=f'fill-anchor-{live_id}').start()
            return live_id

    def remove_room(self, live_id: str) -> bool:
        """
        移除监控房间
        :param live_id: 直播间ID
        :return: 是否成功
        """
        with self.lock:
            monitored_room = self.active_rooms.pop(live_id, None)
            if not monitored_room:
                logger.warning(f"房间 {live_id} 不在活跃列表中")
                return False

        try:
            monitored_room.stop()
        except Exception as e:
            logger.error(f"移除房间 {live_id} 时停止监控失败: {e}")
            return False

        logger.info(f"移除监控房间: live_id={live_id}")
        return True

    def get_room(self, live_id: str) -> Optional[MonitoredRoom]:
        """获取监控房间实例"""
        return self.active_rooms.get(live_id)

    def get_room_by_live_id(self, live_id: str) -> Optional[MonitoredRoom]:
        """根据live_id获取监控房间实例"""
        return self.active_rooms.get(live_id)

    def start_room(self, live_id: str) -> bool:
        """
        启动房间监控
        :param live_id: 直播间ID
        :return: 是否成功
        """
        already_running = False
        with self.lock:
            room = self.data_service.get_live_room(live_id)
            if room and (room.archived_at or room.status == 'archived'):
                logger.warning(f"房间 {live_id} 已归档，需要恢复后才能启动")
                return False

            monitored_room = self.active_rooms.get(live_id)
            if not monitored_room:
                # 房间不在活跃列表中，检查数据库中是否存在
                if not room:
                    logger.warning(f"房间 {live_id} 在数据库中不存在")
                    return False

                # 如果数据库状态为 monitoring，先重置为 stopped
                if room.status == 'monitoring':
                    logger.info(f"房间 {live_id} 数据库状态为 monitoring，重置为 stopped")
                    self.data_service.update_live_room_status(
                        live_id,
                        'stopped',
                        '启动前重置状态'
                    )

                # 创建 MonitoredRoom 实例并添加到活跃列表
                monitored_room = MonitoredRoom(
                    live_id=live_id,
                    manager=self,
                    socketio=self.socketio
                )
                self.active_rooms[live_id] = monitored_room
                logger.info(f"重新创建监控房间实例: live_id={live_id}")
            elif monitored_room.shutdown_event.is_set() and monitored_room.thread and monitored_room.thread.is_alive():
                logger.info(f"房间 {live_id} 上一次停止尚未完全退出，创建新监控实例")
                monitored_room = MonitoredRoom(
                    live_id=live_id,
                    manager=self,
                    socketio=self.socketio
                )
                self.active_rooms[live_id] = monitored_room
            elif monitored_room.thread and monitored_room.thread.is_alive():
                already_running = True

        if already_running:
            logger.warning(f"房间 {live_id} 的监控线程已在运行")
            self.data_service.update_live_room(live_id, auto_reconnect=True)
            return True

        # 添加防风控启动延迟。不要持有全局房间锁，避免挡住停止/启动操作。
        if config.ANTI_DETECTION_ENABLED and config.ANTI_DETECTION_THREAD_START_INTERVAL > 0:
            time.sleep(config.ANTI_DETECTION_THREAD_START_INTERVAL)

        # 防风控延迟的 3 秒窗口内若房间被 stop（实例已弹出 active_rooms），
        # 不得强行拉起：否则产生脱离管理器的孤儿线程，可演变为同房间双份采集
        if self.active_rooms.get(live_id) is not monitored_room:
            logger.warning(f'启动房间 {live_id} 时发现已在本轮延迟中被停止，放弃启动')
            return True

        # 用户手动启动监控时，重新启用自动重连
        self.data_service.update_live_room(live_id, auto_reconnect=True)
        self.data_service.update_live_room_status(
            live_id,
            'offline',
            '监控启动中...'
        )

        monitored_room.start()
        return True

    def stop_room(self, live_id: str) -> bool:
        """
        停止房间监控
        :param live_id: 直播间ID
        :return: 是否成功
        """
        with self.lock:
            monitored_room = self.active_rooms.pop(live_id, None)
            if not monitored_room:
                # 房间不在活跃列表中，但可能数据库状态为 monitoring
                # 检查并修复状态不一致
                room = self.data_service.get_live_room(live_id)
                if room and room.status in ('monitoring', 'offline', 'waiting', 'error'):
                    logger.warning(f"房间 {live_id} 不在活跃列表中但数据库状态为 {room.status}，重置状态")
                    self.data_service.update_live_room_status(
                        live_id,
                        'stopped',
                        '状态不一致，已重置'
                    )
                    return True
                logger.warning(f"房间 {live_id} 不存在")
                return False

        monitored_room.stop()
        return True

    def restart_failed_rooms(self) -> int:
        """
        重启失败的房间
        :return: 重启的房间数量
        """
        restarted = 0
        with self.lock:
            rooms_to_restart = []

            for live_id, monitored_room in list(self.active_rooms.items()):
                # 检查是否需要重启
                room = self.data_service.get_live_room(live_id)
                if room and not room.archived_at and room.status in ('error', 'stopped') and room.auto_reconnect:
                    # 检查线程是否已停止
                    if not monitored_room.thread or not monitored_room.thread.is_alive():
                        rooms_to_restart.append(live_id)

            for live_id in rooms_to_restart:
                monitored_room = self.active_rooms.get(live_id)
                if monitored_room:
                    monitored_room.start()
                    restarted += 1
                    logger.info(f"重启失败的房间: live_id={live_id}")

        return restarted

    def get_all_rooms_status(self) -> list:
        """获取所有房间的状态"""
        with self.lock:
            status_list = []
            for live_id, monitored_room in self.active_rooms.items():
                room = self.data_service.get_live_room(live_id)
                if room:
                    status_list.append({
                        'live_id': room.live_id,
                        'anchor_name': room.anchor_name,
                        'status': room.status,
                        'monitor_type': room.monitor_type,
                        'auto_reconnect': room.auto_reconnect,
                        'reconnect_count': room.reconnect_count,
                        'is_active': monitored_room.thread and monitored_room.thread.is_alive(),
                        'stats': monitored_room.get_stats()
                    })
            return status_list

    def update_douyin_cookie(self, douyin_cookie: str, reconnect_active: bool = True) -> int:
        """
        同步 Cookie 到运行中的房间。
        :return: 已同步的运行中房间数量
        """
        updated = 0
        with self.lock:
            for live_id, monitored_room in self.active_rooms.items():
                if monitored_room.fetcher:
                    try:
                        if reconnect_active:
                            monitored_room.cookie_refresh_requested = True
                            monitored_room.reconnect_count = 0
                            self.data_service.update_live_room_reconnect(live_id, 0)
                        monitored_room.fetcher.update_douyin_cookie(douyin_cookie, reconnect=reconnect_active)
                        updated += 1
                    except Exception as e:
                        logger.warning(f"同步 Cookie 到房间 {live_id} 失败: {e}")
        return updated

    def shutdown(self):
        """关闭所有房间"""
        with self.lock:
            rooms_to_stop = list(self.active_rooms.items())
            self.active_rooms.clear()

        for live_id, monitored_room in rooms_to_stop:
            try:
                monitored_room.stop()
            except Exception as e:
                logger.error(f"关闭房间 {live_id} 时出错: {e}")

        logger.info("所有监控房间已关闭")

    def get_display_status(self) -> list:
        """
        获取所有房间的状态摘要（供终端状态面板调用）
        :return: 房间状态列表
        """
        rows = []
        try:
            all_rooms = self.data_service.list_live_rooms()
            for room in all_rooms:
                live_id = room.live_id
                row = {
                    'anchor_name': room.anchor_name or live_id,
                    'live_id': live_id,
                    'status': room.status or 'stopped',
                    'current_user_count': 0,
                    'total_income': 0,
                    'error_message': room.error_message if hasattr(room, 'error_message') else '',
                }
                monitored = self.active_rooms.get(live_id)
                if monitored:
                    row['current_user_count'] = monitored.stats.get('current_user_count', 0)
                    row['total_income'] = monitored.stats.get('total_income', 0)
                rows.append(row)
        except Exception as e:
            logger.error(f"获取显示状态失败: {e}")
        return rows
