# -*- coding: utf-8 -*-
"""2026-09-11 特权飘屏修复后的数据回填：
1) 把今天黑白场(session 137)因 bug 丢失入库的 3 条陈泽-特权飘屏补进 chat_messages；
2) 同步 total_chat_count；
3) 补 15:07:19 首条弹幕(特权飘屏)的行为事件（success=false：当时未真正推送）；
4) 运行态验证 match_user 数字 uid 命中。
只跑一次，可重复执行（先查重）。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import datetime

from models.database import ChatMessage, LiveSession, MpBehaviorEvent
from services.data_service import DataService

ds = DataService()
s = ds.get_session()

ROWS = [
    ('2026-09-11 15:07:19', '300啥也不出啊？'),
    ('2026-09-11 15:07:49', '叫爹'),
    ('2026-09-11 15:09:21', '不用做了 我给你免了 走个面'),
]

added = 0
for t, c in ROWS:
    dt = datetime.strptime(t, '%Y-%m-%d %H:%M:%S')
    exists = (s.query(ChatMessage)
              .filter(ChatMessage.live_session_id == 137,
                      ChatMessage.user_id == '63871524957',
                      ChatMessage.created_at == dt)
              .first())
    if exists:
        print('跳过(已存在):', t, c)
        continue
    m = ChatMessage(live_id='heibai9799', live_session_id=137,
                    anchor_name='黑白-（恩师kaisa）', user_id='63871524957',
                    user_name='陈泽-', content=c, message_type='privilege')
    m.created_at = dt
    s.add(m)
    added += 1
s.commit()
print('chat_messages 回填:', added, '条')

sess = s.query(LiveSession).get(137)
cnt = s.query(ChatMessage).filter(ChatMessage.live_session_id == 137).count()
sess.total_chat_count = cnt
s.commit()
print('session137 total_chat_count =', cnt)

ts = int(datetime.strptime('2026-09-11 15:07:19', '%Y-%m-%d %H:%M:%S').timestamp())
payload = {'ts': ts, 'etype': 'chat', 'user': '陈泽-', 'room': '黑白-（恩师kaisa）',
           'content': '【特权飘屏】300啥也不出啊？', 'success': False, 'kind': ''}
dup = s.query(MpBehaviorEvent).filter(MpBehaviorEvent.ts == ts,
                                      MpBehaviorEvent.etype == 'chat').first()
if dup:
    print('行为事件已存在，跳过')
else:
    s.add(MpBehaviorEvent(ts=ts, etype='chat', success=False, payload=payload))
    s.commit()
    print('行为事件已补:', payload['content'])

from services.behavior_watch import match_user
hit = match_user('陈泽-', '63871524957')
print('match_user 数字uid命中:', bool(hit), '->', (hit or {}).get('id'))
