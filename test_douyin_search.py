# -*- coding: utf-8 -*-
"""一次性试验：抖音 web 用户搜索接口（general/search/single, aweme_user_general）
能否用现有 a_bogus+Cookie 机制按抖音号查出 sec_uid。容器内跑。
"""
import sys
import urllib.parse as _up

sys.path.insert(0, '/app')

import requests

from api.dynamics import _get_douyin_fetcher, _douyin_ms_token

keyword = sys.argv[1] if len(sys.argv) > 1 else '9896719.'
fetcher = _get_douyin_fetcher('rongyiming77')

params = {
    'device_platform': 'webapp', 'aid': '6383', 'channel': 'channel_pc_web',
    'search_channel': 'aweme_user_general', 'keyword': keyword,
    'offset': '0', 'count': '10', 'query_correct_type': '1', 'is_filter_search': '0',
    'from_group_id': '', 'camera_type': '', 'enter_from': 'search_tab',
    'sort_type': '0', 'publish_time': '0',
    'filter_search_limit_from': '', 'filter_search_limit_to': '',
    'cookie_enabled': 'true', 'platform': 'PC', 'downlink': '10',
    'effective_type': '4g', 'round_trip_time': '50',
}
a = fetcher.get_a_bogus(params)
url = ('https://www.douyin.com/aweme/v1/web/general/search/single/?'
       + _up.urlencode(params) + '&a_bogus=' + str(a))
headers = fetcher._headers_with_cookie({'msToken': _douyin_ms_token()})
headers['Referer'] = 'https://www.douyin.com/'
r = requests.get(url, headers=headers, timeout=(3, 12))
print('HTTP', r.status_code, 'len', len(r.text))
try:
    j = r.json()
except Exception:
    print('非JSON:', r.text[:300])
    sys.exit(0)
print('status_code=', j.get('status_code'), 'msg=', j.get('status_msg'))
data = j.get('data')
if isinstance(data, list):
    found = 0
    for card in data:
        u = card.get('aweme_user_info') or {}
        if not u:
            continue
        found += 1
        print('--- 用户卡:', 'sec=', u.get('sec_uid'),
              '| unique_id=', u.get('unique_id'),
              '| short_id=', u.get('short_id'),
              '| nick=', u.get('nickname'))
    if not found:
        print('无用户卡, 原始data前2项:', str(data[:2])[:400])
else:
    print('data非列表:', str(j)[:400])
