# -*- coding: utf-8 -*-
import sys
import urllib.parse as _up
sys.path.insert(0, "/app")
import requests
from api.dynamics import _get_douyin_fetcher, _douyin_ms_token

fetcher = _get_douyin_fetcher("rongyiming77")

# 无Cookie裸会话（只带UA）试正式搜索
params = {"device_platform": "webapp", "aid": "6383", "channel": "channel_pc_web",
          "search_channel": "aweme_user_general", "keyword": "873645658",
          "offset": "0", "count": "10", "query_correct_type": "1", "is_filter_search": "0",
          "from_group_id": "", "enter_from": "tab_search", "search_source": "normal_search",
          "list_type": "multi", "is_need_vertical": "0", "is_https_red": "1",
          "enable_filter": "0", "video_type": "0", "pc_client_type": "pc",
          "cookie_enabled": "true", "platform": "PC", "downlink": "10",
          "effective_type": "4g", "round_trip_time": "50",
          "cookie_enabled": "true"}
a = fetcher.get_a_bogus(params)
url = ("https://www.douyin.com/aweme/v1/web/general/search/single/?"
       + _up.urlencode(params) + "&a_bogus=" + str(a))
r = requests.get(url, headers={"User-Agent": fetcher.user_agent,
                               "Referer": "https://www.douyin.com/"}, timeout=(3, 12))
n = 0
try:
    j = r.json()
    for card in (j.get("data") or []):
        u = card.get("aweme_user_info") or {}
        if u:
            n += 1
            print("用户:", u.get("unique_id"), u.get("sec_uid", "")[:30], u.get("nickname"))
    print("无Cookie搜索 | HTTP", r.status_code, "| status:", j.get("status_code"), "| 用户卡:", n)
except Exception as e:
    print("无Cookie搜索 异常:", e, r.text[:150])
