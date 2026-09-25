#!/bin/bash
# 每日清理小程序用户表中未开启任何提醒类型的死用户（types 为空数组或 NULL）。
# 勿用 NOT LIKE '%live%'：face 等新类型用户会被误删；且应用侧整表重写会复活被删用户，
# 本脚本只做兜底清理，真正语义以应用内 _STORE_LOCK 写路径为准。
LOG=/root/DouyinLiveHub/scripts/clean_dead_users.log
PW=$(grep '^MYSQL_ROOT_PASSWORD=' /root/DouyinLiveHub/.env | cut -d= -f2)
DELETED=$(docker exec douyin-live-mysql mysql -uroot -p"$PW" douyin_live -N -e "DELETE FROM mp_users WHERE types IS NULL OR JSON_LENGTH(types) = 0; SELECT ROW_COUNT();" 2>/dev/null)
REMAIN=$(docker exec douyin-live-mysql mysql -uroot -p"$PW" douyin_live -N -e "SELECT COUNT(*) FROM mp_users;" 2>/dev/null)
echo "$(date '+%Y-%m-%d %H:%M:%S') 删除死用户 ${DELETED:-0} 个，剩余 ${REMAIN:-?} 个" >> "$LOG"
