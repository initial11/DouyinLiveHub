# -*- coding: utf-8 -*-
"""补齐 session137 剩余 4 条特权飘屏 + 重建下播总结为完整 9 条。幂等可重跑。"""
import json
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from models.database import ChatMessage, LiveSession, MpBehaviorEvent
from services.data_service import DataService

ds = DataService()
s = ds.get_session()

# 存档实锤的 7 条特权飘屏（前 3 条已回填，脚本会自动跳过）
ALL = [
    ('2026-09-11 15:07:19', '300啥也不出啊？'),
    ('2026-09-11 15:07:49', '叫爹'),
    ('2026-09-11 15:09:21', '不用做了 我给你免了 走个面'),
    ('2026-09-11 15:11:02', '？来个大惩罚的 我上马力'),
    ('2026-09-11 15:21:13', '来个暴击卡 我祝你破鼎'),
    ('2026-09-11 15:22:33', '赢了能让他剃光头吗？'),
    ('2026-09-11 15:32:24', '我是不是盖你的'),
    ('2026-09-11 15:38:54', '给你什么面子啊'),      # 普通弹幕（已在库，自动跳过）
    ('2026-09-11 15:39:58', '我还有很多抖币'),      # 普通弹幕（已在库，自动跳过）
]

added = 0
for t, c in ALL:
    dt = datetime.strptime(t, '%Y-%m-%d %H:%M:%S')
    exists = (s.query(ChatMessage)
              .filter(ChatMessage.live_session_id == 137,
                      ChatMessage.user_id == '63871524957',
                      ChatMessage.created_at == dt)
              .first())
    if exists:
        print('已存在:', t, c)
        continue
    m = ChatMessage(live_id='heibai9799', live_session_id=137,
                    anchor_name='黑白-（恩师kaisa）', user_id='63871524957',
                    user_name='陈泽-', content=c,
                    message_type='chat' if t >= '2026-09-11 15:38' else 'privilege')
    m.created_at = dt
    s.add(m)
    added += 1
s.commit()
print('本次新补:', added, '条')

cnt = s.query(ChatMessage).filter(ChatMessage.live_session_id == 137).count()
sess = s.get(LiveSession, 137)
sess.total_chat_count = cnt
s.commit()
print('session137 total_chat_count =', cnt)

# 重建下播总结事件为完整 9 条（按时间合并）
report_ts = int(datetime.strptime('2026-09-11 16:06:32', '%Y-%m-%d %H:%M:%S').timestamp())
ev = s.query(MpBehaviorEvent).filter(MpBehaviorEvent.ts == report_ts,
                                     MpBehaviorEvent.etype == 'chat').first()
if ev is None:
    print('未找到 16:06:32 的下播总结事件！')
else:
    lines = ['%s %s' % (t[11:], c) for t, c in ALL]
    ev.payload = dict(ev.payload or {}) | {'content': '\n'.join(lines)}
    s.commit()
    print('下播总结已重建为', len(lines), '条:')
    print(ev.payload['content'])
