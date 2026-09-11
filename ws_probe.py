# -*- coding: utf-8 -*-
"""一次性 WS 礼物探针（容器内跑，不碰生产监控）：
用法: python ws_probe.py <room_id> <秒数> <fresh|active>
fresh=全新注册 ttwid；active=复用生产活跃 ttwid。
输出各 method 到达计数 + GiftMessage 到达时间线，回答"新身份能否收到礼物"。"""
import sys
import time
import gzip
import threading

sys.path.insert(0, '/app')
import websocket
from protobuf.douyin import PushFrame, Response
from crawler import fetcher as F

ROOM_ID = sys.argv[1]
DURATION = int(sys.argv[2])
MODE = sys.argv[3] if len(sys.argv) > 3 else 'fresh'

if MODE == 'fresh':
    ttwid = F._register_ttwid()
else:
    ttwid = F._get_active_ttwid()
print('mode=%s ttwid=%s...' % (MODE, (ttwid or 'NONE')[:24]), flush=True)

# 复刻生产 Cookie 头：登录 Cookie(douyin_cookie.txt) + ttwid
cookie_str = 'ttwid=' + ttwid
try:
    with open('/app/data/douyin_cookie.txt', encoding='utf-8') as f:
        dc = f.read().strip()
    if dc:
        cookie_str = dc + '; ttwid=' + ttwid
        print('已附带登录 Cookie: %s...(%d 字节)' % (dc[:40], len(dc)), flush=True)
except Exception as e:
    print('读 Cookie 失败(仅 ttwid):', e, flush=True)

wss = (f"wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/?app_name=douyin_web"
       f"&version_code=180800&webcast_sdk_version=1.0.14-beta.0"
       f"&update_version_code=1.0.14-beta.0&compress=gzip&device_platform=web&cookie_enabled=true"
       f"&screen_width=1536&screen_height=864&browser_language=zh-CN&browser_platform=Win32"
       f"&browser_name=Mozilla"
       f"&browser_version=5.0%20(Windows%20NT%2010.0;%20Win64;%20x64)%20AppleWebKit/537.36%20(KHTML,"
       f"%20like%20Gecko)%20Chrome/126.0.0.0%20Safari/537.36"
       f"&browser_online=true&tz_name=Asia/Shanghai"
       f"&cursor=d-1_u-1_fh-7392091211001140287_t-1721106114633_r-1"
       f"&internal_ext=internal_src:dim|wss_push_room_id:{ROOM_ID}|wss_push_did:7319483754668557238"
       f"|first_req_ms:1721106114541|fetch_time:1721106114633|seq:1|wss_info:0-1721106114633-0-0|"
       f"wrds_v:7392094459690748497"
       f"&host=https://live.douyin.com&aid=6383&live_id=1&did_rule=3&endpoint=live_pc&support_wrds=1"
       f"&user_unique_id=7319483754668557238&im_path=/webcast/im/fetch/&identity=audience"
       f"&need_persist_msg_count=15&insert_task_id=&live_reason=&room_id={ROOM_ID}&heartbeatDuration=0")
wss += '&signature=' + F.generateSignature(wss)

counts = {}
gift_times = []
lock = threading.Lock()


def on_message(ws, message):
    try:
        package = PushFrame().parse(message)
        response = Response().parse(gzip.decompress(package.payload))
        if response.need_ack:
            ack = PushFrame(log_id=package.log_id, payload_type='ack',
                            payload=response.internal_ext.encode('utf-8')).SerializeToString()
            ws.send(ack, websocket.ABNF.OPCODE_BINARY)
        with lock:
            for m in response.messages_list:
                counts[m.method] = counts.get(m.method, 0) + 1
                if m.method == 'WebcastGiftMessage':
                    gift_times.append(round(time.time() % 1000, 1))
    except Exception as e:
        print('decode err:', e, flush=True)


def heartbeat(ws):
    while True:
        try:
            ws.send(PushFrame(payload_type='hb').SerializeToString(), websocket.ABNF.OPCODE_PING)
        except Exception:
            return
        time.sleep(10)


headers = {
    'cookie': cookie_str,
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
}
app = websocket.WebSocketApp(wss, header=headers, on_message=on_message)
threading.Thread(target=heartbeat, args=(app,), daemon=True).start()
t = threading.Timer(DURATION, app.close)
t.start()
app.run_forever()

print('---- %s 秒结果 (mode=%s) ----' % (DURATION, MODE), flush=True)
print('GiftMessage 到达数:', counts.get('WebcastGiftMessage', 0), '时间点:', gift_times[:20], flush=True)
print('ChatMessage 到达数:', counts.get('WebcastChatMessage', 0), flush=True)
top = sorted(counts.items(), key=lambda kv: -kv[1])[:10]
print('Top方法:', ', '.join('%s=%s' % kv for kv in top), flush=True)
