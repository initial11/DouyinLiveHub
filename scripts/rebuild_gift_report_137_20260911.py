# -*- coding: utf-8 -*-
"""重建 session137(黑白) 礼物总结事件：按 gift_messages.total_value 补上累计钻石。幂等可重跑。"""
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from models.database import GiftMessage, MpBehaviorEvent
from services.data_service import DataService

ds = DataService()
s = ds.get_session()

rows = (s.query(GiftMessage.gift_name, GiftMessage.gift_count,
                GiftMessage.gift_price, GiftMessage.total_value, GiftMessage.created_at)
        .filter(GiftMessage.live_id == 'heibai9799',
                GiftMessage.live_session_id == 137,
                GiftMessage.user_id == '63871524957')
        .order_by(GiftMessage.created_at)
        .all())

lines = []
total = 0
for r in rows:
    t = r.created_at.strftime('%H:%M:%S') if r.created_at else ''
    value = int(r.total_value or 0) or int((r.gift_price or 0) * (r.gift_count or 0))
    total += value
    lines.append('{} 【{}×{}】累计{}钻'.format(t, (r.gift_name or '礼物'), int(r.gift_count or 0), value))

lines.append('合计 【共{}笔】累计{}钻'.format(len(lines), total))

print('按库重算', len(lines), '条礼物，合计', total, '钻:')
print('\n'.join(lines))

report_ts = int(datetime.strptime('2026-09-11 16:06:32', '%Y-%m-%d %H:%M:%S').timestamp())
ev = s.query(MpBehaviorEvent).filter(MpBehaviorEvent.ts == report_ts,
                                     MpBehaviorEvent.etype == 'gift').first()
if ev is None:
    print('未找到礼物总结事件！')
else:
    ev.payload = dict(ev.payload or {}) | {'content': '\n'.join(lines)}
    s.commit()
    print('礼物总结事件已重建（累计钻石版）')
