"""2026-09-11 一次性迁移：小程序侧 5 个 JSON 存储 -> MySQL 表。

容器内运行：docker exec douyin-live-monitor python /app/scripts/migrate_json_to_mysql_20260911.py
按当前 JSON 全量重建表内数据（迁移期旧代码真源仍是 JSON，可重复执行）。
迁移完成并重启后，JSON 文件变为静态备份，不再被读写；
新表随每日 mysqldump（scripts/db_backup.sh）自动备份。

对应关系：
- api/subscriptions.json   -> mp_users（services/mp_mysql_store.py 拆已知列+extra 兜底列）
- api/feature_flags.json   -> mp_kv(k='feature_flags')
- data/behavior_watch.json -> mp_kv(k='behavior_config')
- data/behavior_events.json-> mp_behavior_events（payload 存原始全字段）
- data/push_logs.json      -> mp_push_logs（payload 存原始全字段）
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from services import mp_mysql_store as st

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(rel, default):
    try:
        with open(os.path.join(ROOT, rel), encoding='utf-8') as f:
            return json.load(f)
    except Exception as e:
        print(f'WARN 读取 {rel} 失败: {e}，按空处理')
        return default


def main():
    users = _load('api/subscriptions.json', {})
    st.users_save(users)

    flags = _load('api/feature_flags.json', {})
    if isinstance(flags, dict) and flags:
        st.flags_save(flags)

    cfg = _load('data/behavior_watch.json', {})
    if isinstance(cfg, dict) and cfg:
        st.behavior_config_save(cfg)

    events = _load('data/behavior_events.json', [])
    st.behavior_events_save(events)

    logs = _load('data/push_logs.json', [])
    st.push_logs_save(logs)

    ok = True
    checks = [
        ('mp_users', len(users), len(st.users_all())),
        ('mp_kv(flags)', len(flags) if isinstance(flags, dict) else 0, len(st.flags_all())),
        ('mp_kv(behavior_config)', len(cfg) if isinstance(cfg, dict) else 0, len(st.behavior_config_all())),
        ('mp_behavior_events', len(events), len(st.behavior_events_all())),
        ('mp_push_logs', len(logs), len(st.push_logs_all())),
    ]
    for name, before, after in checks:
        mark = 'OK ' if before == after else 'MISMATCH'
        if before != after:
            ok = False
        print(f'{mark} {name}: json={before} mysql={after}')

    sample = st.users_all().get('oZ88Exjy0kIuTEAEwDdmetk19YVI')
    if sample:
        print('抽查用户 oZ88...:', {k: sample.get(k) for k in ('nickname', 'types', 'credit_count', 'tool_unlocked')},
              'token前6:', (sample.get('user_token') or '')[:6])
    print('MIGRATION', 'SUCCESS' if ok else 'HAS MISMATCH')


if __name__ == '__main__':
    main()
