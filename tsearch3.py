# -*- coding: utf-8 -*-
import sys, json
import urllib.parse as _up
sys.path.insert(0, "/app")
import requests
from api.dynamics import _get_douyin_fetcher, _douyin_ms_token

fetcher = _get_douyin_fetcher("rongyiming77")
headers = fetcher._headers_with_cookie({"msToken": _douyin_ms_token()})
headers["Referer"] = "https://www.douyin.com/"

def sug(keyword):
    params = {"device_platform": "webapp", "aid": "6383", "channel": "channel_pc_web",
              "keyword": keyword, "search_channel": "aweme_user_general",
              "query_correct_type": "1", "is_filter_search": "0", "from_group_id": "",
              "enter_from": "tab_search", "search_source": "normal_search",
              "cookie_enabled": "true", "platform": "PC", "downlink": "10",
              "effective_type": "4g", "round_trip_time": "50"}
    a = fetcher.get_a_bogus(params)
    url = "https://www.douyin.com/aweme/v1/web/search/sug/?" + _up.urlencode(params) + "&a_bogus=" + str(a)
    r = requests.get(url, headers=headers, timeout=(3, 12))
    j = r.json()
    out = []
    for it in (j.get("data") or []):
        if isinstance(it, dict):
            u = it.get("aweme_user_info") or it.get("user") or {}
            out.append({k: it.get(k) for k in ("type", "word") if k in it} or
                       {k: u.get(k) for k in ("sec_uid", "unique_id", "short_id", "nickname")})
    return j, out

for kw in ["9896719.", "873645658", "woaihualai666"]:
    j, out = sug(kw)
    print("== 关键词:", kw, "| status:", j.get("status_code"))
    if not out:
        print("   原始data:", str(j.get("data"))[:500])
    for o in out[:4]:
        print("  ", o)
