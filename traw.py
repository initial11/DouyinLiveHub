# -*- coding: utf-8 -*-
import sys
import urllib.parse as _up
sys.path.insert(0, "/app")
import requests
from api.dynamics import _get_douyin_fetcher, _douyin_ms_token, _home_tunnel_proxies

fetcher = _get_douyin_fetcher("76084627741")
SEC = "MS4wLjABAAAAiL0kRbxL-vErlkJX3g4eRNPiNFwLxd8v8dtLTR5C_0HXonhSgyMAfNN"
params = {"device_platform": "webapp", "aid": "6383", "channel": "channel_pc_web",
          "sec_user_id": SEC, "max_cursor": "0", "locate_query": "false",
          "show_live_replay_strategy": "1", "need_all_list_categories": "0",
          "count": "18", "version_code": "170400", "version_name": "17.4.0",
          "cookie_enabled": "true", "platform": "PC", "downlink": "10",
          "effective_type": "4g", "round_trip_time": "50"}
a = fetcher.get_a_bogus(params)
url = "https://www.douyin.com/aweme/v1/web/aweme/post/?" + _up.urlencode(params) + "&a_bogus=" + str(a)
headers = fetcher._headers_with_cookie({"msToken": _douyin_ms_token()})
headers["Referer"] = "https://www.douyin.com/user/%s?showTab=post" % SEC
px = _home_tunnel_proxies()
print("使用代理:", bool(px))
r = fetcher.session.get(url, headers=headers, timeout=(6, 15), proxies=px)
print("HTTP", r.status_code, "len", len(r.text), "| aweme_list:", "aweme_list" in r.text)
print("body前200:", r.text[:200].replace(chr(10), " "))
