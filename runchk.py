# -*- coding: utf-8 -*-
import sys
sys.path.insert(0, "/app")
from services.work_watch import check_once
from services.data_service import DataService
n = check_once(DataService())
print("本轮检出并推送:", n, "条")
