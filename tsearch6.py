# -*- coding: utf-8 -*-
import sys
import urllib.parse as _up
sys.path.insert(0, "/app")
import requests
from api.dynamics import _get_douyin_fetcher, _douyin_ms_token

fetcher = _get_douyin_fetcher("rongyiming77")

# 1. 取一个易代理IP
pr = requests.get("http://api3.ydaili.cn/tools/BMeasureApi.ashx?action=BEAPI&secret=4D30DD0EA9F82FB6E550CE3B4DD7FF1A8D3995B6C3FAE1D8BA42A3A78DC3EA8C28BFFAE36C09FAA&number=1&orderId=SH20220410201427726&format=json&type=1&jsonMeta=1111", timeout=8)
print("代理API返回:", pr.text[:120])
try:
    j = pr.json()
    d = (j.get("data") or [None])[0]
    ip, port = d.get("ip"), d.get("port")
except Exception as e:
    print("解析失败", e); sys.exit(0)
if not ip:
    print("无可用代理（可能余额/套餐问题）"); sys.exit(0)
px = "http://%s:%s" % (ip, port)
print("使用代理:", px)

# 2. 走代理搜普通观众抖音号
params = {"device_platform": "webapp", "aid": "6383", "channel": "channel_pc_web",
          "search_channel": "aweme_user_general", "keyword": "873645658",
          "offset": "0", "count": "10", "query_correct_type": "1", "is_filter_search": "0",
          "from_group_id": "", "enter_from": "tab_search", "search_source": "normal_search",
          "list_type": "multi", "is_need_vertical": "0", "is_https_red": "1",
          "enable_filter": "0", "video_type": "0", "pc_client_type": "pc",
          "cookie_enabled": "true", "platform": "PC", "downlink": "10",
          "effective_type": "4g", "round_trip_time": "50"}
a = fetcher.get_a_bogus(params)
url = ("https://www.douyin.com/aweme/v1/web/general/search/single/?"
       + _up.urlencode(params) + "&a_bogus=" + str(a))
headers = fetcher._headers_with_cookie({"msToken": _douyin_ms_token()})
headers["Referer"] = "https://www.douyin.com/"
r = requests.get(url, headers=headers, timeout=(5, 15), proxies={"http": px, "https": px})
print("HTTP", r.status_code, "len", len(r.text))
try:
    j = r.json()
    for card in (j.get("data") or []):
        u = card.get("aweme_user_info") or {}
        if u:
            print("命中:", u.get("unique_id"), "| sec:", u.get("sec_uid"), "| 昵称:", u.get("nickname"))
    if not (j.get("data") or []):
        print("仍为空, status:", j.get("status_code"))
except Exception as e:
    print("解析失败:", e, r.text[:150])
