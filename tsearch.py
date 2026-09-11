# -*- coding: utf-8 -*-
import sys, time
import urllib.parse as _up
sys.path.insert(0, "/app")
import requests
from api.dynamics import _get_douyin_fetcher, _douyin_ms_token

fetcher = _get_douyin_fetcher("rongyiming77")

def try_search(keyword, tag):
    params = {
        "device_platform": "webapp", "aid": "6383", "channel": "channel_pc_web",
        "search_channel": "aweme_user_general", "keyword": keyword,
        "offset": "0", "count": "10", "query_correct_type": "1", "is_filter_search": "0",
        "from_group_id": "", "camera_type": "", "enter_from": "tab_search",
        "sort_type": "0", "publish_time": "0", "search_source": "normal_search",
        "list_type": "multi", "is_need_vertical": "0", "is_https_red": "1",
        "enable_filter": "0", "video_type": "0", "pc_client_type": "pc",
        "cookie_enabled": "true", "platform": "PC", "downlink": "10",
        "effective_type": "4g", "round_trip_time": "50",
    }
    a = fetcher.get_a_bogus(params)
    url = ("https://www.douyin.com/aweme/v1/web/general/search/single/?"
           + _up.urlencode(params) + "&a_bogus=" + str(a))
    headers = fetcher._headers_with_cookie({"msToken": _douyin_ms_token()})
    headers["Referer"] = "https://www.douyin.com/"
    r = requests.get(url, headers=headers, timeout=(3, 12))
    secs = []
    try:
        j = r.json()
        data = j.get("data") or []
        for card in (data if isinstance(data, list) else []):
            u = card.get("aweme_user_info") or {}
            if u:
                secs.append((u.get("unique_id"), u.get("sec_uid", "")[:24], u.get("nickname")))
        print(tag, "| HTTP", r.status_code, "| status_code:", j.get("status_code"), "| 用户卡:", len(secs), "|", secs[:3])
    except Exception as e:
        print(tag, "解析失败:", e, r.text[:150])

try_search("9896719.", "A-带点号")
time.sleep(2)
try_search("woaihualai666", "B-无点号")
