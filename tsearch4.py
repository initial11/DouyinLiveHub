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
              "offset": "0", "count": "10", "source": "normal_search",
              "search_source": "normal_search", "query_correct_type": "1",
              "is_filter_search": "0", "from_group_id": "", "enter_from": "tab_search",
              "cookie_enabled": "true", "platform": "PC", "downlink": "10",
              "effective_type": "4g", "round_trip_time": "50"}
    a = fetcher.get_a_bogus(params)
    url = "https://www.douyin.com/aweme/v1/web/search/sug/?" + _up.urlencode(params) + "&a_bogus=" + str(a)
    r = requests.get(url, headers=headers, timeout=(3, 12))
    return r.text

for kw in ["9896719.", "873645658"]:
    txt = sug(kw)
    print("== 关键词:", kw, "| len:", len(txt))
    try:
        j = json.loads(txt)
        print("   顶层键:", list(j.keys()))
        data = j.get("data")
        if isinstance(data, dict):
            print("   data键:", list(data.keys()))
            for k, v in data.items():
                if isinstance(v, list) and v:
                    print("   列表", k, "首项:", json.dumps(v[0], ensure_ascii=False)[:400])
        else:
            print("   原始:", txt[:400])
    except Exception as e:
        print("   非JSON:", txt[:200])
