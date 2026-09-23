#!/bin/bash
# 每日清理小程序用户表中未开启推送的死用户（types 不含 live）
LOG=/root/DouyinLiveHub/scripts/clean_dead_users.log
DELETED=$(docker exec douyin-live-mysql mysql -uroot -proot123 douyin_live -N -e "DELETE FROM mp_users WHERE types NOT LIKE '%live%'; SELECT ROW_COUNT();" 2>/dev/null)
REMAIN=$(docker exec douyin-live-mysql mysql -uroot -proot123 douyin_live -N -e "SELECT COUNT(*) FROM mp_users;" 2>/dev/null)
echo "$(date '+%Y-%m-%d %H:%M:%S') 删除死用户 ${DELETED:-0} 个，剩余 ${REMAIN:-?} 个" >> "$LOG"
