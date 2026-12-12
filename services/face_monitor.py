#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
直播间人脸监控 v2（2026-09-21 用户需求更新）
- 只在手机端直播时检测人脸（横屏/电脑推流跳过）
- 同房间 1 场直播只推送一次
- 匹配度 <75% 的截帧图片直接删除
"""
# ---- 腾讯云 SDK 守卫导入（2026-12-12）：包未安装时给出明确错误而非
# UnboundLocalError 掩盖（新机部署漏装依赖时 except 子句引用未绑定名会二次崩溃）----
try:
    import os as _os_tc
    from tencentcloud.common import credential as _tc_credential
    from tencentcloud.common.profile.client_profile import ClientProfile as _tc_ClientProfile
    from tencentcloud.common.profile.http_profile import HttpProfile as _tc_HttpProfile
    from tencentcloud.common.exception.tencent_cloud_sdk_exception import TencentCloudSDKException
    from tencentcloud.iai.v20200303 import iai_client as _tc_iai_client, models as _tc_iai_models
    _TENCENT_SDK_OK = True
except ImportError as _e:
    _TENCENT_SDK_OK = False
    _TENCENT_SDK_ERR = str(_e)

import sys, os, json, time, base64, subprocess, threading
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import requests

BAIDU_API_KEY = 'ecVxxAg9pp3mnk0izBs7BgG2'
BAIDU_SECRET_KEY = 'LSYK3xosfbJwVoqvlAyToRTaeZavP2R0'
FACE_GROUP = 'zemen'
TENCENT_GROUP = 'zemen_face'  # 腾讯云人员库 GroupId

try:
    import config as _config
    HOME_LIVE_IDS = set(str(x) for x in (_config.HOME_COOKIE_LIVE_IDS or ['9896719.', 'woaihualai666', '76084627741']))
except Exception:
    HOME_LIVE_IDS = {'9896719.', 'woaihualai666', '76084627741'}
MATCH_THRESHOLD = 75
CHECK_INTERVAL = 30
FFMPEG_TIMEOUT = 15

# 命中截图目录（持久化，供运行日志人脸卡展示）+ 环形保留张数
FACE_HITS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'data', 'face_hits')
FACE_HITS_KEEP = 50

_logger = None
_data_service = None
# lid -> 已推送的 LiveSession.id：一场直播只推一次，下播自动解锁，重启后场次未变也不会重推
_notified_sessions = {}
_session_resolution = {}   # session_id -> (w, h) 首次检测到的分辨率

_token_cache = {'token': '', 'expire': 0}

def _log(level, msg):
    if _logger:
        getattr(_logger, level)(f'[人脸监控] {msg}')
    else:
        print(f'[{level}] [人脸监控] {msg}')

def _baidu_token():
    if _token_cache['token'] and time.time() < _token_cache['expire']:
        return _token_cache['token']
    r = requests.get('https://aip.baidubce.com/oauth/2.0/token', params={
        'grant_type': 'client_credentials',
        'client_id': BAIDU_API_KEY,
        'client_secret': BAIDU_SECRET_KEY
    }, timeout=10)
    d = r.json()
    _token_cache['token'] = d['access_token']
    _token_cache['expire'] = time.time() + d.get('expires_in', 2592000) - 300
    return d['access_token']

def _search_face(image_path):
    """发送图片到腾讯云人脸搜索（人员库 zemen_face），返回 (score, user_id) 或 (None, None) 表示出错。

    2026-09-27 从百度迁移：百度免费测试包(1000次)已耗尽且协议客户端被限；
    腾讯云人脸识别 SearchFaces 每月免费 1 万次，Score 口径同为 0~100。"""
    try:
        with open(image_path, 'rb') as f:
            img_b64 = base64.b64encode(f.read()).decode()
    except Exception:
        return None, None
    if not _TENCENT_SDK_OK:
        _log('error', f'腾讯云 SDK 未安装，人脸搜索不可用（pip install tencentcloud-sdk-python）：{_TENCENT_SDK_ERR}')
        return None, None
    try:
        cred = _tc_credential.Credential(
            _os_tc.getenv('TAI_SECRET_ID', ''), _os_tc.getenv('TAI_SECRET_KEY', ''))
        prof = _tc_ClientProfile(httpProfile=_tc_HttpProfile(endpoint='iai.tencentcloudapi.com',
                                                             reqTimeout=15))
        client = _tc_iai_client.IaiClient(cred, 'ap-guangzhou', prof)

        req = _tc_iai_models.SearchFacesRequest()
        req.GroupIds = [TENCENT_GROUP]
        req.MaxFaceNum = 10
        req.MaxPersonNum = 10  # 每张脸最多返回10个最相似人员（当前库仅陈泽）
        req.Image = img_b64
        resp = client.SearchFaces(req)

        best_score = None
        for res in (resp.Results or []):
            for cand in (res.Candidates or []):
                if best_score is None or cand.Score > best_score:
                    best_score = cand.Score
        if best_score is None:
            return 0, ''
        return best_score, ''
    except Exception as e:
        _log('warning', f'腾讯人脸搜索异常({type(e).__name__}): {getattr(e, "message", "") or e}')
        return None, None


def _capture_frame(stream_url, output_path):
    """用 FFmpeg 从直播流中截取一帧。"""
    try:
        subprocess.run(
            ['ffmpeg', '-y', '-timeout', '10000000',
             '-i', stream_url,
             '-frames:v', '1', '-q:v', '3',
             '-f', 'image2', output_path],
            capture_output=True, timeout=FFMPEG_TIMEOUT)
        return os.path.exists(output_path) and os.path.getsize(output_path) > 1000
    except Exception:
        return False

def _get_stream_info(live_id):
    """获取直播流地址 + 分辨率。

    优先 reflow 接口（免 cookie 免签名，机房实测稳定；需已缓存的数字 room_id，
    长期监控房间在开播检测阶段都会缓存）；reflow 拿不到流时回退 enter API
    （带 cookie，部分房间/时段返回空流）。返回 (flv_url, width, height) 或 (None, 0, 0)。"""
    try:
        from crawler.fetcher import _cache_get_room_id
        rid = _cache_get_room_id(str(live_id))
        if rid:
            url = ('https://webcast.amemv.com/webcast/room/reflow/info/'
                   '?type_id=0&live_id=1&version_code=99.9.9&app_id=1128'
                   f'&room_id_str={rid}&room_id={rid}')
            # 必须免 Cookie 裸请求 + 移动端 UA（带 Web Cookie 会得到降级响应）
            resp = requests.get(url, timeout=(3, 5),
                                headers={'User-Agent': 'com.ss.android.ugc.aweme/110801'})
            if resp.text:
                room = ((resp.json() or {}).get('data') or {}).get('room') or {}
                if room.get('status') == 2:
                    su = room.get('stream_url') or {}
                    flv = su.get('flv_pull_url') or {}
                    u = (flv.get('FULL_HD1') or flv.get('HD1') or flv.get('SD1') or flv.get('SD2') or '')
                    extra = su.get('extra') or {}
                    if u:
                        return u, int(extra.get('width') or 0), int(extra.get('height') or 0)
    except Exception as e:
        _log('warning', f'reflow 取流失败 {live_id}: {e}')
    # 回退：enter API
    try:
        from crawler.fetcher import DouyinLiveWebFetcher
        f = DouyinLiveWebFetcher(live_id=live_id)
        f._ENTER_API_MAX_RETRIES = 1
        data = f._fetch_room_info_from_enter_api()
        if not data or data.get('room_status') != 0:
            return None, 0, 0
        su = data.get('web_stream_url') or {}
        flv = su.get('flv_pull_url') or {}
        url = (flv.get('FULL_HD1') or flv.get('HD1') or flv.get('SD1') or '')
        extra = su.get('extra') or {}
        w = int(extra.get('width') or 0)
        h = int(extra.get('height') or 0)
        return url, w, h
    except Exception as e:
        _log('warning', f'获取流信息失败 {live_id}: {e}')
        return None, 0, 0

def _prune_face_hits():
    """命中截图环形清理：只保留最近 FACE_HITS_KEEP 张。"""
    try:
        files = [os.path.join(FACE_HITS_DIR, f) for f in os.listdir(FACE_HITS_DIR)
                 if f.endswith('.jpg')]
        if len(files) <= FACE_HITS_KEEP:
            return
        files.sort(key=os.path.getmtime)
        for path in files[:-FACE_HITS_KEEP]:
            try:
                os.remove(path)
            except OSError:
                pass
    except Exception:
        pass


def start_face_monitor(logger, data_service):
    """启动人脸监控线程。"""
    global _logger, _data_service
    _logger = logger
    _data_service = data_service

    def worker():
        from datetime import timedelta
        from models.database import LiveSession, SystemEvent, get_china_now
        ds = data_service
        session = ds.get_session()
        _log('info', '人脸监控线程已启动（仅手机端直播检测，阈值75%）')

        # 启动时从 system_events 恢复已推送场次标记（防重启后同场次重复推送）
        try:
            rows = (session.query(SystemEvent)
                    .filter(SystemEvent.event_type == 'face_pushed',
                            SystemEvent.created_at >= get_china_now() - timedelta(days=7))
                    .order_by(SystemEvent.id.asc())
                    .all())
            for ev in rows:
                sid = (ev.event_data or {}).get('session_id')
                if sid and ev.live_id:
                    _notified_sessions[str(ev.live_id)] = sid
            if _notified_sessions:
                _log('info', f'已恢复 {len(_notified_sessions)} 个房间的本场推送标记')
        except Exception as e:
            _log('warning', f'恢复推送标记失败: {e}')
        finally:
            try:
                session.close()
            except Exception:
                pass

        while True:
            session = None
            try:
                session = ds.get_session()
                now = time.time()
                # 仅检测后台勾选的行为监控直播间（与连麦/弹幕/礼物同一房间范围，空=不检测）
                try:
                    from services.behavior_watch import get_config
                    watched_rooms = set(str(x) for x in (get_config().get('rooms') or []))
                except Exception:
                    watched_rooms = set()
                live_sessions = (session.query(LiveSession)
                    .filter(LiveSession.status == 'live').all())
                # 首页三账号任一直播中 → 陈泽不会同时出现在他人房间，跳过人脸检测省配额
                if any(str(ls.live_id) in HOME_LIVE_IDS for ls in live_sessions):
                    live_sessions = []

                for ls in live_sessions:
                    lid = ls.live_id
                    if str(lid) not in watched_rooms:
                        continue
                    # 房间级人脸开关(watch_config.face,缺省开)
                    try:
                        from services.data_service import DataService
                        _wc = DataService().get_live_room(lid)
                        if _wc and _wc.watch_config and not _wc.watch_config.get('face', True):
                            continue
                    except Exception:
                        pass
                    # 场次防重：本场已推送过则整场跳过（省 FFmpeg 截帧与百度调用）
                    if _notified_sessions.get(str(lid)) == ls.id:
                        continue
                    frame_path = ''
                    try:
                        # 获取流信息和分辨率
                        flv_url, w, h = _get_stream_info(lid)
                        if not flv_url:
                            continue

                        # 只检测手机端直播：以首检分辨率为准（防 PK 切分辨率误触发）
                        _res_key = str(ls.id)
                        if _res_key not in _session_resolution and w > 0 and h > 0:
                            _session_resolution[_res_key] = (w, h)
                        init_w, init_h = _session_resolution.get(_res_key, (w, h))
                        if init_w > 0 and init_h > 0 and init_w >= init_h:
                            continue

                        # FFmpeg 截帧
                        frame_path = f'/tmp/fm_{lid}_{int(now)}.jpg'
                        if not _capture_frame(flv_url, frame_path):
                            continue

                        # 百度人脸搜索
                        score, uid = _search_face(frame_path)

                        if score is not None and score >= MATCH_THRESHOLD:
                            # 命中：登记本场次（后续循环直接跳过本场）
                            _notified_sessions[str(lid)] = ls.id
                            _log('info', f'✓ 人脸匹配! {lid} 相似度={score}% — 推送通知')
                            room = ds.get_live_room(lid)
                            anchor = room.anchor_name if room else lid
                            # 推送标记落库：重启后同场次也不重推
                            try:
                                session.add(SystemEvent(
                                    live_id=str(lid), anchor_name=anchor,
                                    event_type='face_pushed',
                                    event_data={'session_id': ls.id, 'score': score}))
                                session.commit()
                            except Exception as e:
                                session.rollback()
                                _log('warning', f'推送标记落库失败: {e}')
                            # 命中截图落盘（环形保留最近 50 张），供运行日志人脸卡展示
                            img_name = ''
                            try:
                                import uuid as _uuid
                                os.makedirs(FACE_HITS_DIR, exist_ok=True)
                                safe_lid = ''.join(ch for ch in str(lid) if ch.isalnum())[:20]
                                img_name = 'face_%d_%s_%s.jpg' % (int(now), safe_lid, _uuid.uuid4().hex[:8])
                                import shutil
                                shutil.move(frame_path, os.path.join(FACE_HITS_DIR, img_name))
                                _prune_face_hits()
                            except Exception as e:
                                _log('warning', f'截图保存失败: {e}')
                                if os.path.exists(frame_path):
                                    os.remove(frame_path)
                            # 命中即写检测事件（与推送解耦：无人订阅/推送关闭也留痕）
                            try:
                                from services.behavior_watch import append_event
                                append_event('face', '陈泽', anchor,
                                             f'人脸匹配 相似度={score}%',
                                             extra={'score': round(float(score), 2), 'image': img_name})
                            except Exception as e:
                                _log('warning', f'人脸事件记录失败: {e}')
                            try:
                                from api.mini_program import notify_event
                                notify_event('face', streamer_name=anchor,
                                             streamer_id=lid,
                                             detail=f'陈泽出现在{anchor}直播间',
                                             skip_streamer_filter=True)
                            except Exception as e:
                                _log('warning', f'人脸推送失败: {e}')
                        else:
                            # 匹配度不到 75%，直接删帧
                            if os.path.exists(frame_path):
                                os.remove(frame_path)
                                _log('info', f'{lid} 相似度={score}% 不足75%，截帧已删除')

                    except Exception as e:
                        _log('warning', f'人脸监控房间异常 {lid}: {e}')
                        try:
                            session.rollback()
                        except Exception:
                            pass
                        try:
                            if frame_path and os.path.exists(frame_path):
                                os.remove(frame_path)
                        except Exception:
                            pass
            except Exception as e:
                _log('warning', f'人脸监控循环异常: {e}')
                if session is not None:
                    try:
                        session.rollback()
                    except Exception:
                        pass
            finally:
                # 每轮关闭会话：REPEATABLE-READ 下复用会话会冻结在启动快照，
                # 启动后开播的场次永远不可见；DB 抖动后不回滚会 pending-rollback 卡死
                if session is not None:
                    try:
                        session.close()
                    except Exception:
                        pass
            time.sleep(CHECK_INTERVAL)

    t = threading.Thread(target=worker, daemon=True)
    t.start()
