# -*- coding: utf-8 -*-
import sys, socket
sys.path.insert(0, "/app")
import requests

s = socket.socket(); s.settimeout(3)
try:
    s.connect(("172.20.0.1", 7891)); print("端口可达: 是")
except Exception as e:
    print("端口可达: 否 -", e); sys.exit(0)
finally:
    s.close()

px = {"http": "socks5h://172.20.0.1:7891", "https": "socks5h://172.20.0.1:7891"}
try:
    r = requests.get("https://myip.ipip.net", proxies=px, timeout=(5, 15))
    print("出口IP:", r.text.strip()[:60])
except Exception as e:
    print("出口IP探测失败:", str(e)[:120]); sys.exit(0)
