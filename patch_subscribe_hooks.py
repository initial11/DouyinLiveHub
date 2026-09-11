#!/usr/bin/env python3
"""
在 ws_handlers/handlers.py 里给「弹幕 / 礼物」加订阅消息钩子。幂等。

钩子用惰性 import + try/except 包裹，即使 api.mini_program 不存在或发送失败，
也绝不会影响原抓取流程。连麦/人脸属于额外检测能力，见 DEPLOY_SUBSCRIBE.md。
"""
import re

PATH = "/root/DouyinLiveHub/ws_handlers/handlers.py"

HOOKS = [
    ("_handle_chat_message", "chat", "直播间有新的弹幕"),
    ("_handle_gift_message", "gift", "收到新礼物"),
]


def _insert_hook(src, method, etype, detail):
    # 匹配完整 def 行（到行尾冒号+换行），避免把钩子插进函数签名中间
    pattern = re.compile(r'^(\s*)def %s\(self,[^\n]*:\n' % method, re.MULTILINE)
    m = pattern.search(src)
    if not m:
        return src, False
    indent = m.group(1) + "    "  # 方法体缩进
    call = ("notify_event('%s', streamer_name=(self.anchor_name or str(self.live_id)), "
            "streamer_id=str(self.live_id), detail='%s')") % (etype, detail)
    hook = "\n".join([
        indent + "try:",
        indent + "    from api.mini_program import notify_event",
        indent + "    " + call,
        indent + "except Exception:",
        indent + "    pass",
    ]) + "\n"
    # 在 def 行末尾（含换行）之后插入钩子
    src = src[:m.end()] + hook + src[m.end():]
    return src, True


with open(PATH, "r", encoding="utf-8") as f:
    src = f.read()

changed = []
already = "from api.mini_program import notify_event" in src

if already:
    print("已存在订阅钩子，跳过")
else:
    for method, etype, detail in HOOKS:
        src, ok = _insert_hook(src, method, etype, detail)
        if ok:
            changed.append(etype)
        else:
            print(f"WARN: 未找到 {method} 方法，请按 DEPLOY_SUBSCRIBE.md 手动添加 {etype} 钩子")

if changed:
    with open(PATH, "w", encoding="utf-8") as f:
        f.write(src)

print("OK changed:", ", ".join(changed) if changed else "none (already patched)")
