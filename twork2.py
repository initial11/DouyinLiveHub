# -*- coding: utf-8 -*-
import sys, datetime
sys.path.insert(0, "/app")
from api.dynamics import _get_douyin_targets, fetch_douyin_posts, _load_cache
from services.data_service import DataService

ds = DataService()
targets = _get_douyin_targets(ds)
print("targets:", [(t.get("live_id"), t.get("name")) for t in targets])
cache = _load_cache()
for lid, name in [("9896719.", "陈泽-"), ("woaihualai666", "陈泽陈泽"), ("76084627741", "活着不玩不如死")]:
    items, err = fetch_douyin_posts(lid, name, "", cache)
    latest = max((x.get("ts") or 0) for x in items) if items else 0
    t = datetime.datetime.fromtimestamp(latest).strftime("%m-%d %H:%M") if latest else "-"
    print(lid, name, "| count:", len(items), "| err:", (err or "")[:50], "| 最新作品:", t)
