"""
抖音直播监控平台 - Flask应用入口
支持多直播间24小时监控、数据持久化存储
"""
import os
import re
import secrets
import threading
import requests
from datetime import datetime, timedelta
from urllib.parse import urlparse

from flask import Flask, render_template, request, jsonify, send_from_directory, session, redirect, url_for, make_response
from flask_socketio import SocketIO, emit, join_room
from sqlalchemy import inspect as sa_inspect, text

import config
from models.database import Base
from services.data_service import DataService
from services.room_manager import RoomManager, MonitoredRoom
from services.scheduler_service import SchedulerService
from services.cookie_health import CookieHealthService, COOKIE_HEALTH_TICK_INTERVAL
from api.rooms import init_rooms_api
from api.mini_program import init_mini_program_api
from api.mp_admin import init_mp_admin_api
from utils.logger import get_logger
from utils.status_display import StatusDisplay

# 使用 loguru 全局日志
logger = get_logger("app")
initialization_lock = threading.Lock()

# 创建Flask应用
app = Flask(__name__)
app.config['SECRET_KEY'] = config.SECRET_KEY
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(days=config.AUTH_SESSION_DAYS)

# 创建Socket.IO实例
socketio = SocketIO(
    app,
    cors_allowed_origins=config.SOCKETIO_CORS_ALLOWED_ORIGINS,
    async_mode=config.SOCKETIO_ASYNC_MODE,
    logger=config.SOCKETIO_LOGGER,
    engineio_logger=config.SOCKETIO_ENGINEIO_LOGGER
)

# 初始化服务
data_service = DataService(config.DATABASE_URL)
# 创建数据库表
data_service.create_tables()

# 数据库迁移：添加新列
def migrate_database(engine):
    """检查并添加新增的数据库列"""
    inspector = sa_inspect(engine)
    migrations = [
        ('chat_messages', 'fans_club_level', 'INTEGER DEFAULT 0'),
        ('gift_messages', 'fans_club_level', 'INTEGER DEFAULT 0'),
        ('room_stats', 'total_like_count', 'INTEGER DEFAULT 0'),
        ('user_contributions', 'like_count', 'INTEGER DEFAULT 0'),
        ('user_contributions', 'gender', 'INTEGER'),
        ('user_contributions', 'follower_count', 'INTEGER'),
        ('user_contributions', 'following_count', 'INTEGER'),
        ('user_contributions', 'age_range', 'INTEGER'),
        ('user_contributions', 'fans_club_level', 'INTEGER DEFAULT 0'),
        ('user_contributions', 'user_level', 'INTEGER DEFAULT 0'),
        ('live_sessions', 'total_like_count', 'INTEGER DEFAULT 0'),
        ('live_rooms', 'archived_at', 'DATETIME NULL'),
    ]
    with engine.connect() as conn:
        for table, column, col_type in migrations:
            columns = [c['name'] for c in inspector.get_columns(table)]
            if column not in columns:
                conn.execute(text(f'ALTER TABLE {table} ADD COLUMN {column} {col_type}'))
                logger.info(f"数据库迁移: {table} 添加列 {column} ({col_type})")
        conn.commit()

migrate_database(data_service.engine)

# 初始化房间管理器
room_manager = RoomManager(data_service, socketio)

# 初始化调度服务
scheduler_service = SchedulerService(room_manager, data_service)

# 初始化 Cookie 健康检测服务
cookie_health_service = CookieHealthService(room_manager, data_service)

# 初始化终端状态面板
status_display = StatusDisplay(room_manager) if config.STATUS_DISPLAY_ENABLED else None


def start_status_display():
    """按配置启动终端状态面板。"""
    if status_display:
        status_display.start()
    else:
        logger.info("终端状态面板已禁用")


def stop_status_display():
    """按配置停止终端状态面板。"""
    if status_display:
        status_display.stop()


def update_env_value(key: str, value: str):
    """更新项目 .env 中的单个键值；不存在则追加。"""
    env_path = config.BASE_DIR / '.env'
    escaped_value = value.replace('\\', '\\\\').replace('"', '\\"')
    line = f'{key}="{escaped_value}"\n'
    if not env_path.exists():
        env_path.write_text(line, encoding='utf-8')
        return

    lines = env_path.read_text(encoding='utf-8').splitlines(keepends=True)
    updated = False
    for index, current in enumerate(lines):
        if current.startswith(f'{key}='):
            lines[index] = line
            updated = True
            break
    if not updated:
        if lines and not lines[-1].endswith('\n'):
            lines[-1] += '\n'
        lines.append(line)
    env_path.write_text(''.join(lines), encoding='utf-8')


# ==================== 路由定义 ====================

def is_authenticated():
    """检查当前请求是否已登录。"""
    if not config.AUTH_REQUIRED:
        return True
    return session.get('authenticated') is True


def get_safe_next(default=None):
    """只允许站内跳转，避免登录后开放重定向。默认进后台首页（隐蔽前缀）。"""
    if default is None:
        default = ADMIN_URL_PREFIX
    next_url = request.args.get('next') or request.form.get('next') or default
    parsed = urlparse(next_url)
    if parsed.netloc or parsed.scheme or not next_url.startswith('/'):
        return default
    return next_url


LOGIN_PAGE_KEY = os.getenv('LOGIN_PAGE_KEY', 'zm9x4k7q2v')


@app.route('/login', methods=['GET', 'POST'])
def login():
    """登录页。账号密码来自环境变量 AUTH_USERNAME/AUTH_PASSWORD。
    GET 需带 ?k=<LOGIN_PAGE_KEY> 暗门钥匙，否则 404 不暴露后台；POST 提交不受限。"""
    if request.method == 'GET' and request.args.get('k') != LOGIN_PAGE_KEY:
        return jsonify({'error': 'not found'}), 404
    if not config.AUTH_REQUIRED:
        return redirect(url_for('index'))

    error = None
    if request.method == 'POST':
        username = (request.form.get('username') or '').strip()
        password = request.form.get('password') or ''
        username_ok = secrets.compare_digest(username, config.AUTH_USERNAME)
        password_ok = secrets.compare_digest(password, config.AUTH_PASSWORD)
        if username_ok and password_ok:
            # 登录成功统一进后台首页（隐蔽前缀）；不跟随 open redirect
            session.clear()
            session.permanent = True
            session['authenticated'] = True
            session['username'] = username
            next_path = get_safe_next()
            if next_path and next_path.startswith(ADMIN_URL_PREFIX):
                return redirect(next_path)
            return redirect(url_for('index'))
        error = '账号或密码错误'

    return render_template('login.html', error=error, next_url=get_safe_next())


@app.route('/logout')
def logout():
    """退出登录。"""
    session.clear()
    return redirect(url_for('login'))


@app.route('/favicon.ico')
def favicon():
    """浏览器标签页图标。"""
    return send_from_directory(app.static_folder, 'favicon.svg', mimetype='image/svg+xml')


@app.route('/healthz')
def healthz():
    """容器健康检查端点，不触发监控自动启动。"""
    return jsonify({'status': 'ok'})



# 静态文件路由
# 等级图标/粉丝团徽章走抖音官方图床（2026-12-09）。两种客户端两条路：
# - Web 面板/新版小程序：前端直接拼官方 URL，直连抖音 CDN，不经服务器；
# - 老版小程序：仍请求本路由。实测微信 <image> 不跟随 302 跨域重定向
#   （会把重定向 HTML 当图片体导致图标裂图），所以本路由改为「代取字节」：
#   从官方图床取图回 200 + 图片字节，带 1 天缓存头让 EdgeOne/浏览器边缘缓存，
#   每个图标每天最多回源一次。官方图床无灰色徽章变体，_gray 与未知文件回落本地。
_DOUYINPIC_BASE = 'https://p11-webcast.douyinpic.com/img/webcast'
_LEVEL_OFFICIAL_URL = _DOUYINPIC_BASE + '/new_user_grade_level_v1_{level}.png~tplv-obj.image'
_FANSCLUB_OFFICIAL_URL = _DOUYINPIC_BASE + '/fansclub_new_advanced_badge_{level}_xmp.png~tplv-obj.image'
_LEVEL_FILENAME_RE = re.compile(r'^level_(\d{1,3})\.png$')
_FANSCLUB_FILENAME_RE = re.compile(r'^fansclub_(\d{1,3})\.png$')
# douyinpic 带 Referer 防盗链，代理取图需带抖音站内 Referer（同 /mini-program/img 代理）
_OFFICIAL_FETCH_HEADERS = {
    'Referer': 'https://www.douyin.com/',
    'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                   '(KHTML, like Gecko) Chrome/120.0 Safari/537.36'),
}


def _serve_official_or_local(url_pattern, match, min_level, max_level, local_dir, filename):
    """合法等级范围：代理官方图床字节（1 天缓存头）；失败/超范围/灰色：回落本地文件。"""
    level = int(match.group(1))
    if min_level <= level <= max_level:
        try:
            r = requests.get(url_pattern.format(level=level),
                             headers=_OFFICIAL_FETCH_HEADERS, timeout=8)
            # 校验 PNG 魔数，防官方改版后回 HTML 错误页当图片下发
            if r.status_code == 200 and r.content[:4] == b'\x89PNG':
                resp = make_response(r.content)
                resp.headers['Content-Type'] = 'image/png'
                resp.headers['Cache-Control'] = 'public, max-age=86400'
                return resp
            logger.warning(f'官方图床返回异常 status={r.status_code} file={filename}，回落本地')
        except Exception as e:
            logger.warning(f'代理官方图床失败 file={filename}: {e}，回落本地')
    return send_from_directory(local_dir, filename)


@app.route('/level_img/<path:filename>')
def serve_level_img(filename):
    """等级图标：官方图床代取，本地兜底"""
    m = _LEVEL_FILENAME_RE.match(filename)
    if m:
        return _serve_official_or_local(_LEVEL_OFFICIAL_URL, m, 1, 75,
                                        'data/level_img', filename)
    return send_from_directory('data/level_img', filename)


@app.route('/fansclub_img/<path:filename>')
def serve_fansclub_img(filename):
    """粉丝团徽章：官方图床代取（_gray 变体无官方地址，走本地）"""
    m = _FANSCLUB_FILENAME_RE.match(filename)
    if m:
        return _serve_official_or_local(_FANSCLUB_OFFICIAL_URL, m, 1, 20,
                                        'data/fansclub_img', filename)
    return send_from_directory('data/fansclub_img', filename)


# 后台入口隐蔽化：管理面板挂到隐蔽前缀下（.env 的 ADMIN_URL_PREFIX 可改），
# 根路径不暴露任何面板痕迹。登录页保留 /login（隐蔽前缀下的页面未登录会被
# before_request 重定向到 /login，泄露其存在性的面极小且登录仍需密码）。
ADMIN_URL_PREFIX = os.getenv('ADMIN_URL_PREFIX', '/admin-7x9k2')


@app.route(ADMIN_URL_PREFIX)
def index():
    """首页 - 房间列表"""
    return render_template('index.html', admin_prefix=ADMIN_URL_PREFIX)


@app.route(ADMIN_URL_PREFIX + '/room/<live_id>')
def room_detail(live_id):
    """房间详情页"""
    room = data_service.get_live_room(live_id)
    if not room:
        return "房间不存在", 404
    return render_template('room.html', live_id=live_id, admin_prefix=ADMIN_URL_PREFIX)


@app.route(ADMIN_URL_PREFIX + '/stats')
def stats_page():
    """数据统计页"""
    return render_template('stats.html', admin_prefix=ADMIN_URL_PREFIX)


@app.route(ADMIN_URL_PREFIX + '/history')
def history_page():
    """历史数据页"""
    return render_template('history.html', admin_prefix=ADMIN_URL_PREFIX)


@app.route(ADMIN_URL_PREFIX + '/mp-users')
def mp_users_page():
    """微信小程序用户管理页"""
    return render_template('mp_users.html', admin_prefix=ADMIN_URL_PREFIX)


@app.route('/api/proxy', methods=['GET'])
def get_proxy_config():
    """获取代理配置"""
    return jsonify({
        'enabled': config.PROXY_ENABLED,
        'host': config.PROXY_HOST,
        'port': config.PROXY_PORT,
        'type': config.PROXY_TYPE
    })


@app.route('/api/proxy', methods=['POST'])
def update_proxy_config():
    """更新代理配置（仅限运行时，重启后恢复为配置文件值）"""
    data = request.get_json()
    enabled = data.get('enabled', False)

    # 更新运行时配置
    config.PROXY_ENABLED = enabled
    if 'host' in data:
        config.PROXY_HOST = data['host']
    if 'port' in data:
        config.PROXY_PORT = int(data['port'])
    if 'type' in data:
        config.PROXY_TYPE = data['type']

    logger.info(f"代理配置已更新: enabled={enabled}, host={config.PROXY_HOST}, port={config.PROXY_PORT}")

    return jsonify({
        'success': True,
        'enabled': config.PROXY_ENABLED,
        'host': config.PROXY_HOST,
        'port': config.PROXY_PORT,
        'type': config.PROXY_TYPE
    })


@app.route('/api/douyin-cookie', methods=['GET'])
def get_douyin_cookie_config():
    """获取 Cookie 配置状态与健康状态，不返回 Cookie 明文。"""
    cookie = config.DOUYIN_COOKIE or ''
    health = cookie_health_service.snapshot()
    # 进程启动后从未测活过时自动补一次，避免面板显示"未知"仍需手动点击测活
    if cookie and health.get('status') == 'unknown' and not health.get('last_check_time'):
        health = cookie_health_service.run_probe(trigger='auto')
    return jsonify({
        'configured': bool(cookie),
        'length': len(cookie),
        'health': health
    })


@app.route('/api/douyin-cookie', methods=['POST'])
def update_douyin_cookie_config():
    """动态更新抖音 Cookie，并同步到运行中的监控实例。"""
    data = request.get_json() or {}
    cookie = ' '.join((data.get('cookie') or '').splitlines()).strip()
    reconnect_active = data.get('reconnect_active', True)

    if cookie and len(cookie) > 50000:
        return jsonify({'error': 'Cookie 过长'}), 400

    config.DOUYIN_COOKIE = cookie
    # 写入 Cookie 文件：docker restart 不重读 .env，以此文件兜底防丢失
    try:
        (config.BASE_DIR / 'data' / 'douyin_cookie.txt').write_text(cookie, encoding='utf-8')
    except Exception as _e:
        logger.warning(f"写入 douyin_cookie.txt 失败: {_e}")
    persisted = True
    persist_error = None
    try:
        update_env_value('DOUYIN_COOKIE', cookie)
    except Exception as e:
        persisted = False
        persist_error = str(e)
        logger.warning(f"写入 .env 失败，Cookie 仅在当前运行时生效: {e}")
    updated_rooms = room_manager.update_douyin_cookie(cookie, reconnect_active=reconnect_active)
    # 立即测活：粘贴完 Cookie 马上知道是否有效（清空时返回 unconfigured）
    health = cookie_health_service.run_probe(trigger='cookie_updated', skip_debounce=True)

    logger.info(f"抖音 Cookie 已更新: configured={bool(cookie)}, updated_rooms={updated_rooms}, reconnect_active={reconnect_active}, persisted={persisted}")

    return jsonify({
        'success': True,
        'configured': bool(cookie),
        'length': len(cookie),
        'updated_rooms': updated_rooms,
        'reconnect_active': reconnect_active,
        'persisted': persisted,
        'persist_error': persist_error,
        'health': health
    })


@app.route('/api/douyin-cookie/check', methods=['POST'])
def check_douyin_cookie():
    """手动触发一次 Cookie 测活，同步返回健康状态（跳过防抖）。"""
    snapshot = cookie_health_service.run_probe(trigger='manual', skip_debounce=True)
    return jsonify(snapshot)


# ==================== Socket.IO事件 ====================

@socketio.on('connect')
def handle_connect():
    """客户端连接"""
    if not is_authenticated():
        logger.warning(f"拒绝未登录 Socket.IO 连接: {request.sid}")
        return False
    logger.debug(f"客户端连接: {request.sid}")


@socketio.on('disconnect')
def handle_disconnect():
    """客户端断开"""
    logger.debug(f"客户端断开: {request.sid}")


@socketio.on('join')
def handle_join(data):
    """客户端加入房间"""
    live_id = data.get('live_id')
    if live_id:
        join_room(f'room_{live_id}')
        logger.debug(f"客户端 {request.sid} 加入房间 {live_id}")
        emit('joined', {'live_id': live_id})

        # 主动推送当前统计数据给刚加入的客户端
        monitored_room = room_manager.active_rooms.get(live_id)
        if monitored_room:
            # 房间正在监控，推送实时数据
            rank_list = monitored_room.get_contribution_rank(100)

            # 获取当前场次数据
            current_session_data = None
            if monitored_room.fetcher and monitored_room.fetcher.current_session_id:
                session = data_service.get_current_live_session(live_id)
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

            # 获取房间状态
            room = data_service.get_live_room(live_id)
            room_status = room.status if room else None
            room_error_message = room.error_message if room else None

            emit(f'room_{live_id}_stats', {
                'room_status': room_status,
                'room_error_message': room_error_message,
                'current_user_count': monitored_room.stats['current_user_count'],
                'total_user_count': monitored_room.stats['total_user_count'],
                'total_like_count': monitored_room.stats.get('total_like_count', 0),
                'total_income': monitored_room.stats['total_income'],
                'contributor_count': monitored_room.stats['contributor_count'],
                'contributor_info': rank_list,
                'like_rank_list': monitored_room.get_like_rank(100),
                'current_session': current_session_data
            })
            logger.debug(f"推送统计数据给加入的客户端: room_{live_id}")


# ==================== 应用启动和关闭 ====================

def auto_start_24h_rooms():
    """后台自动启动所有 24 小时监控房间。"""
    # 自动启动所有24小时监控房间
    rooms_24h = data_service.get_24h_monitor_rooms()
    for room in rooms_24h:
        room_id = room_manager.add_room(room.live_id, monitor_type='24h', auto_reconnect=True)
        if room_id:
            room_manager.start_room(room_id)
            logger.info(f"自动启动24小时监控: {room.live_id}")


def initialize_once_async():
    """首次普通请求时异步执行初始化，避免页面请求被监控启动阻塞。"""
    if scheduler_service.scheduler.running:
        return

    if getattr(app, '_initialized', False):
        return

    with initialization_lock:
        if getattr(app, '_initialized', False):
            return
        app._initialized = True
        thread = threading.Thread(
            target=auto_start_24h_rooms,
            daemon=True,
            name="auto-start-24h-rooms"
        )
        thread.start()


# 初始化API路由
rooms_bp = init_rooms_api(data_service, room_manager, socketio)
app.register_blueprint(rooms_bp)

# 注册微信小程序接口蓝图
mini_bp = init_mini_program_api(data_service, room_manager)
app.register_blueprint(mini_bp)

# 启动连麦检测轮询（enter 接口 linker_map，25s 间隔）
try:
    from services.behavior_watch import start_linkmic_poller
    start_linkmic_poller(data_service)
except Exception as _e:
    logger.warning(f'连麦轮询启动失败: {_e}')

# 注册小程序用户管理（Web 管理面板）蓝图
app.register_blueprint(init_mp_admin_api(data_service))


@app.after_request
def fansclub_cors(resp):
    """粉丝团查询接口（自用 HTML 页）跨域头：页面可放置于任意位置使用。"""
    if request.path.startswith('/api/fansclub/'):
        resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp


# ==================== 带宽优化（3Mbps 小水管关键改动） ====================
# 200 人并发时 3Mbps（≈375KB/s 总出口）是第一瓶颈，gzip 可把 JSON/HTML 体积压到 1/5~1/10。
GZIP_MIN_SIZE = 500          # 小于 500B 的响应不值得压（CPU 换不来带宽）
GZIP_TYPES = {'application/json', 'text/html', 'text/css', 'application/javascript',
              'text/plain', 'image/svg+xml'}
STATIC_CACHE_LONG = 'public, max-age=604800'   # 等级/粉丝团图标基本不变，缓存 7 天
STATIC_CACHE_SHORT = 'public, max-age=3600'    # 常规静态资源缓存 1 小时

import gzip as _gzip


@app.after_request
def compress_and_cache(resp):
    """响应 gzip 压缩 + 静态资源缓存头。跳过流式响应与已压缩内容。"""
    try:
        ctype = (resp.content_type or '').split(';')[0].strip().lower()
        # 客户端不支持 gzip 就不压
        accept_encoding = request.headers.get('Accept-Encoding', '')
        if 'gzip' not in accept_encoding.lower():
            return resp
        # 已有 Content-Encoding / 状态码不适合压缩 / 类型不匹配则跳过
        if (resp.headers.get('Content-Encoding')
                or resp.status_code not in (200, 304)
                or resp.direct_passthrough
                or ctype not in GZIP_TYPES):
            return resp

        if resp.status_code == 200:
            body = b''.join(resp.response)
            if len(body) >= GZIP_MIN_SIZE:
                compressed = _gzip.compress(body, compresslevel=5)  # 5 是速度/压缩比平衡点
                if len(compressed) < len(body):
                    resp.set_data(compressed)
                    resp.headers['Content-Encoding'] = 'gzip'
                    resp.headers['Content-Length'] = str(len(compressed))
                    resp.headers['Vary'] = 'Accept-Encoding'

        # 静态资源缓存头：200 人重复加载同一批图标/页面时直接命中浏览器缓存，不耗出口带宽
        if request.path.startswith('/static/') or request.path in ('/favicon.ico',):
            resp.headers['Cache-Control'] = STATIC_CACHE_SHORT
        elif request.path.startswith(('/level_img/', '/fansclub_img/')):
            resp.headers['Cache-Control'] = STATIC_CACHE_LONG
    except Exception as _e:
        logger.warning(f"gzip/缓存头处理失败: {_e}")
    return resp


@app.before_request
def initialize():
    """每个请求前检查初始化并执行登录保护。"""
    if request.endpoint == 'healthz':
        return None

    initialize_once_async()

    if not config.AUTH_REQUIRED or is_authenticated():
        return None

    allowed_endpoints = {'login', 'static', 'favicon', 'serve_level_img', 'serve_fansclub_img'}
    if request.endpoint in allowed_endpoints:
        return None

    if request.method == 'OPTIONS':
        return None

    # 微信小程序公开接口（自带签名，无需 web 登录）
    if request.path.startswith('/api/mini-program/') or request.path.startswith('/api/fansclub/') or request.path in (
        '/', '/api/ping', '/api/get_openid', '/api/bootstrap',
        '/api/status', '/api/history',
    ):
        return None

    if request.path.startswith('/api/'):
        return jsonify({'error': '未登录'}), 401

    return redirect(url_for('login', next=request.full_path if request.query_string else request.path))


@app.route('/')
def landing_page():
    """API 域名根路径：产品介绍页（static/index.html）。"""
    import os
    from flask import send_file
    return send_file(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'static', 'index.html'),
                     mimetype='text/html')


# 远程 shutdown 事件已删除：面板前端从不 emit 它，纯属跨站可触发的远程杀开关
# （需要停服时用宿主机 docker restart，不走 Socket.IO）


_background_services_started = False


def _start_background_services():
    """启动定时任务与后台线程。

    gunicorn 以 `gunicorn app:app` 模块导入方式加载，不会执行 __main__ 块；
    该函数改为模块级调用，保证 python app.py 直跑与 gunicorn 两种启动方式下
    调度器/Cookie 探测/人脸监控/终端面板都照常启动。幂等，防重复启动。
    """
    global _background_services_started
    if _background_services_started:
        return
    _background_services_started = True
    try:
        # 注册 Cookie 健康检查任务（tick 内部自行判断定时/被动触发时机）
        scheduler_service.add_job(
            cookie_health_service.tick,
            'interval',
            seconds=COOKIE_HEALTH_TICK_INTERVAL,
            id='cookie_health_tick',
            name='Cookie健康检查'
        )

        # 启动调度服务
        scheduler_service.start()

        # 启动自动测活：已配置 Cookie 时进程启动后立即探测一次，
        # 避免面板在首个调度 tick（最长 5 分钟）前一直显示"未知"
        def _startup_cookie_probe():
            try:
                import time as _time
                _time.sleep(5)
                if config.DOUYIN_COOKIE and cookie_health_service.snapshot().get('status') == 'unknown':
                    cookie_health_service.run_probe(trigger='startup')
            except Exception as _e:
                logger.warning(f'启动自动测活失败: {_e}')

        threading.Thread(target=_startup_cookie_probe, daemon=True, name='cookie-health-startup').start()

        # 启动终端状态面板
        start_status_display()

        # 启动人脸监控线程（检测陈泽出现在被监控直播间画面中）
        try:
            from services.face_monitor import start_face_monitor
            start_face_monitor(logger, data_service)
        except Exception as e:
            logger.error(f'人脸监控启动失败: {e}')

        logger.info("抖音直播监控平台启动中...")
        logger.info(f"数据库: {config.DATABASE_URL}")
    except Exception:
        logger.exception("后台服务启动失败")


# 模块级启动后台服务（gunicorn 导入路径与 python app.py 直跑路径都会经过这里）
_start_background_services()


if __name__ == '__main__':
    try:
        # 运行Flask应用
        socketio.run(
            app,
            debug=config.DEBUG,
            host='0.0.0.0',
            port=int(os.environ.get('APP_PORT', '7654')),
            allow_unsafe_werkzeug=True
        )
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在关闭...")
        stop_status_display()
        room_manager.shutdown()
        scheduler_service.stop()
        data_service.close_session()
    finally:
        stop_status_display()
        logger.info("应用已关闭")
