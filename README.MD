# DouyinLiveHub — 抖音直播监控后端（泽门小助手）

Flask + MySQL + WebSocket 的抖音直播监控与微信小程序后端。
前端：starwatch-miniapp（Gitee 私有仓库）。

## 核心能力

- **开播检测**：reflow → enter → 直播页 HTML 三通道轮询（~1.1s 周期）；开播时间口径 = 检测命中时刻（system_events `detected` 埋点，历史页与推送均用此时刻）
- **WS 消息消费**（ws_handlers/）：弹幕、礼物、进出、点赞、房间统计（RoomStats 与 RoomUserSeq 双源取峰值）、粉丝团灯牌事件、**特权飘屏/醒目留言识别入库**（chat_messages.message_type = screen/privilege，身份取数字 id_str）
- **行为监控**（services/behavior_watch.py）：被监控用户在监控房间的首条弹幕/首份礼物/连麦上麦——**命中即写运行日志**，功能开关只控制是否推微信；下播自动生成逐条总结（礼物行带【礼物×N】累计X钻 + 合计行）
- **微信订阅消息推送**：64 路线程池并发 + 连接池复用 + 额度批量落账；收到 43101 自动清零本地额度对齐微信侧
- **小程序 API**（api/mini_program.py）：状态/历史/运行日志/单场报告与贡献榜/订阅额度/免打扰/仅推陈泽主账号/隐藏工具解锁/**粉丝团查询**/功能开关
- **灯牌查询**：观众×主播点对点查粉丝团等级与点亮状态（user_fans_club_status：1=点亮 2=熄灭）；**抖音号→sec_uid** 走 iesdouyin 游客接口 `web/api/v2/user/info/?unique_id=`（免 Cookie 免签名）；主播昵称同源获取（1h 缓存）
- **动态**：抖音作品更新轮询（work_watch，只报检测命中）+ 微博动态
- **管理后台**：模板 templates/mp_users.html + api/mp_admin.py（订阅用户管理、行为监控配置、推送/事件日志）

## 数据库（douyin_live）

- 监控表：live_rooms / live_sessions / room_stats / chat_messages / gift_messages / user_contributions / system_events
- 小程序表（2026-09-11 由 5 个 JSON 文件迁入）：**mp_users**（已知列 + extra 兜底列）/ **mp_kv**（功能开关+行为配置）/ **mp_behavior_events** / **mp_push_logs**——读写统一走 `services/mp_mysql_store.py`，随每日 mysqldump 自动备份

## 目录

```
api/            mini_program 小程序API | rooms 后台数据 | mp_admin 用户面板 | dynamics 动态
services/       room_manager 检测循环 | data_service 数据库层 | behavior_watch 行为监控
                push_log 推送日志 | work_watch 作品轮询 | mp_mysql_store 小程序存储适配层
ws_handlers/    抖音 WS 消息分发（弹幕/礼物/飘屏/连麦/粉丝团/RoomStats）
crawler/        fetcher 抓取与签名 | js/ a_bogus 等签名脚本
models/         SQLAlchemy 模型
scripts/        运维与迁移脚本（db_backup 每日备份、JSON→MySQL 迁移等）
templates/      管理后台页面（mp_users.html）
data/           运行时数据（Cookie/缓存/图标/采样），【不入库】
```

## 部署

```bash
docker compose up -d        # app=douyin-live-monitor:7654 + db=douyin-live-mysql
```

- 环境变量见 `.env`（数据库/SECRET_KEY/WX 密钥/后台账号，**不入库**）
- 健康检查：`GET /healthz`
- 管理后台：`/mp-users`（Web 登录）

## 运维要点

- 日志：`logs/app_YYYY-MM-DD.log`（`docker logs` 只有 WARNING 级以上）
- 备份：`scripts/db_backup.sh` 每日 04:00 整库 mysqldump → /www/backup/database/（7 天轮转）
- 恢复 .py 备份后必须删 `__pycache__` 再重启
- 改代码：改完提交并 `git push gitee main`（Gitee 私有仓库；令牌嵌在 remote URL，仅 root 可读）
- Cookie 失效征兆：礼物断流入库归零而礼物榜消息仍在刷 → 更新 `data/douyin_cookie.txt` 后重启容器
