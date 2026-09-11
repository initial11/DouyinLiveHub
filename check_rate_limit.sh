#!/bin/bash
# 抖音直播监控 - 限流自动检查脚本
# 由 crontab 每5分钟执行：统计最近5分钟 enter 接口空响应(限流)次数并记录到日志
CONTAINER=douyin-live-monitor
DOCKER=/usr/bin/docker
LOG=/root/DouyinLiveHub/rate_limit_monitor.log

TS=$(date '+%Y-%m-%d %H:%M:%S')
EMPTY=$($DOCKER logs --since 5m --no-color "$CONTAINER" 2>/dev/null | grep -c '空响应')

echo "$TS | 空响应(5min)=$EMPTY" >> "$LOG"

if [ "$EMPTY" -gt 60 ]; then
  echo "$TS | [严重告警] 限流明显升级(空响应=$EMPTY/5min)，建议退回10秒轮询" >> "$LOG"
elif [ "$EMPTY" -gt 40 ]; then
  echo "$TS | [提示] 限流偏高(空响应=$EMPTY/5min)，关注趋势" >> "$LOG"
fi
