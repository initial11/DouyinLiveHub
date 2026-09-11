#!/bin/bash
# 每日数据库备份：mysqldump压缩单文件，保留7天
PW=$(grep MYSQL_ROOT_PASSWORD /root/DouyinLiveHub/.env | cut -d= -f2)
DATE=$(date +%Y-%m-%d)
DEST=/www/backup/database/douyin_live_${DATE}.sql.gz
docker exec douyin-live-mysql mysqldump -uroot -p"$PW" --databases douyin_live --single-transaction --routines --triggers 2>/dev/null | gzip > "$DEST"
# 校验非空
if [ ! -s "$DEST" ]; then echo "[$DATE] 备份失败: 文件为空" >> /www/backup/database/backup.log; exit 1; fi
SIZE=$(du -h "$DEST" | cut -f1)
echo "[$DATE] 备份成功 $SIZE" >> /www/backup/database/backup.log
# 保留最近7天
ls -t /www/backup/database/douyin_live_*.sql.gz 2>/dev/null | tail -n +8 | xargs -r rm -f
