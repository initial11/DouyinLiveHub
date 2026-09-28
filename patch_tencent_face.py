"""人脸搜索切换到腾讯云：注册陈泽人脸 + 替换 _search_face（百度配额1000次耗尽后停摆，腾讯每月免费1万次）。

前置：容器 venv 需 tencentcloud-sdk-python-iai；.env 需 TAI_SECRET_ID / TAI_SECRET_KEY。
"""
import base64
import json
import sys

SECRET_ID = sys.argv[1]
SECRET_KEY = sys.argv[2]

# ---------- 1) 安装腾讯 SDK（venv 为独立卷，重建容器不丢） ----------
import subprocess
r = subprocess.run(['docker', 'exec', 'douyin-live-monitor', 'python', '-m', 'pip', 'install', '-q',
                    'tencentcloud-sdk-python-iai'], capture_output=True, text=True)
if r.returncode != 0:
    print('SDK安装失败:', r.stderr[-500:])
    sys.exit(1)
print('1) 腾讯SDK安装完成')

# ---------- 2) .env 写入密钥 ----------
pe = '/root/DouyinLiveHub/.env'
lines = open(pe, encoding='utf-8').read().splitlines()
out = []
seen = set()
want = {'TAI_SECRET_ID': SECRET_ID, 'TAI_SECRET_KEY': SECRET_KEY}
for ln in lines:
    key = ln.split('=')[0] if '=' in ln else ''
    if key in want:
        if key not in seen:
            out.append(key + '=' + want[key])
            seen.add(key)
    else:
        out.append(ln)
for key, val in want.items():
    if key not in seen:
        out.append(key + '=' + val)
open(pe, 'w', encoding='utf-8', newline='').write('\n'.join(out) + '\n')
print('2) .env 密钥写入完成')

# ---------- 3) face_monitor.py: _search_face 整函数替换为腾讯 SearchFaces ----------
p = '/root/DouyinLiveHub/services/face_monitor.py'
src = open(p, encoding='utf-8').read()

start = src.index('def _search_face(image_path):')
end = src.index('\ndef _capture_frame', start)
old_fn = src[start:end]

new_fn = '''def _search_face(image_path):
    """发送图片到腾讯云人脸搜索（人员库 zemen_face），返回 (score, user_id) 或 (None, None) 表示出错。

    2026-09-27 从百度迁移：百度免费测试包(1000次)已耗尽且协议客户端被限；
    腾讯云人脸识别 SearchFaces 每月免费 1 万次，Score 口径同为 0~100。"""
    try:
        with open(image_path, 'rb') as f:
            img_b64 = base64.b64encode(f.read()).decode()
    except Exception:
        return None, None
    try:
        import os
        from tencentcloud.common import credential
        from tencentcloud.common.profile.client_profile import ClientProfile
        from tencentcloud.common.profile.http_profile import HttpProfile
        from tencentcloud.common.exception.tencent_cloud_sdk_exception import TencentCloudSDKException
        from tencentcloud.iai.v20200303 import iai_client, models as iai_models

        cred = credential.Credential(
            os.getenv('TAI_SECRET_ID', ''), os.getenv('TAI_SECRET_KEY', ''))
        prof = ClientProfile(httpProfile=HttpProfile(endpoint='iai.tencentcloudapi.com',
                                                     reqTimeout=15))
        client = iai_client.IaiClient(cred, 'ap-guangzhou', prof)

        req = iai_models.SearchFacesRequest()
        req.GroupIds = [TENCENT_GROUP]
        req.MaxFaceNum = 1
        req.Image = img_b64
        resp = client.SearchFaces(req)

        best_score = None
        for res in (resp.Results or []):
            for cand in (res.Candidates or []):
                if best_score is None or cand.Score > best_score:
                    best_score = cand.Score
        if best_score is None:
            return 0, ''
        return best_score, ''
    except TencentCloudSDKException as e:
        _log('warning', f'腾讯人脸搜索失败: {e.message or e}')
        return None, None
    except Exception as e:
        _log('warning', f'腾讯人脸搜索异常: {e}')
        return None, None

'''

src = src[:start] + new_fn + src[end:]

# 3b) 顶部加 TENCENT_GROUP 常量 + base64 已有 import? 检查
if 'import base64' not in src:
    src = src.replace('import subprocess', 'import base64\nimport subprocess', 1)
a = "FACE_GROUP = 'zemen'"
assert src.count(a) == 1, 'FACE_GROUP 锚点'
src = src.replace(a, a + "\nTENCENT_GROUP = 'zemen_face'  # 腾讯云人员库 GroupId")

open(p, 'w', encoding='utf-8', newline='').write(src)
print('3) _search_face 已切换腾讯云 SearchFaces')
print('（建库+注册人脸在容器重建后由 register_face.py 执行）')
