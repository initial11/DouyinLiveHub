# -*- coding: utf-8 -*-
import sys, json
import urllib.parse as _up
sys.path.insert(0, "/app")
import requests
from api.dynamics import _get_douyin_fetcher, _douyin_ms_token

fetcher = _get_douyin_fetcher("rongyiming77")
headers = fetcher._headers_with_cookie({"msToken": _douyin_ms_token()})
headers["Referer"] = "https://www.douyin.com/"

def call(name, base, params):
    a = fetcher.get_a_bogus(params)
    url = base + _up.urlencode(params) + "&a_bogus=" + str(a)
    try:
        r = requests.get(url, headers=headers, timeout=(3, 12))
        txt = r.text
        hit = "MS4wLjABAAAA" in txt
        print(name, "| HTTP", r.status_code, "| len", len(txt), "| 含sec:", hit)
        if hit:
            import re
            m = re.findall(r"MS4wLjABAAAA[A-Za-z0-9_-]{20,}", txt)
            print("   sec样本:", m[:2])
            i = txt.find("unique_id")
            if i >= 0:
                print("   上下文:", txt[max(0,i-80):i+80])
        else:
            print("   片段:", txt[:200])
    except Exception as e:
        print(name, "异常:", e)

common = {"device_platform": "webapp", "aid": "6383", "channel": "channel_pc_web",
          "cookie_enabled": "true", "platform": "PC", "downlink": "10",
          "effective_type": "4g", "round_trip_time": "50"}

p = dict(common); p.update({"keyword": "9896719.", "search_channel": "aweme_user_general",
                            "offset": "0", "count": "10", "source": "normal_search",
                            "search_source": "normal_search", "query_correct_type": "1",
                            "is_filter_search": "0", "from_group_id": "", "enter_from": "tab_search"})
call("sug联想", "https://www.douyin.com/aweme/v1/web/search/sug/?", p)

p2 = dict(common); p2.update({"keyword": "9896719.", "search_channel": "aweme_general",
                              "offset": "0", "count": "10", "query_correct_type": "1",
                              "is_filter_search": "0", "from_group_id": "", "layout_type": "0",
                              "is_need_vertical": "0", "search_id": "", "impression_info": ""})
call("mixed综合搜索", "https://www.douyin.com/aweme/v1/web/general/search/single/?", p2)

p3 = dict(common); p3.update({"keyword": "9896719.", "offset": "0", "count": "10",
                              "search_source": "tab_search", "query_correct_type": "1"})
call("discover旧搜索", "https://www.douyin.com/aweme/v1/web/discover/search/?", p3)
