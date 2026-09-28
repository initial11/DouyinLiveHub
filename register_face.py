"""建库+注册人脸（幂等v2）：去掉 Tags 参数 + 确保人脸存在 + 自测搜索。"""
import base64

from tencentcloud.common import credential
from tencentcloud.common.profile.client_profile import ClientProfile
from tencentcloud.common.profile.http_profile import HttpProfile
from tencentcloud.common.exception.tencent_cloud_sdk_exception import TencentCloudSDKException
from tencentcloud.iai.v20200303 import iai_client, models as iai_models
import os

cred = credential.Credential(os.environ['TAI_SECRET_ID'], os.environ['TAI_SECRET_KEY'])
prof = ClientProfile(httpProfile=HttpProfile(endpoint='iai.tencentcloudapi.com', reqTimeout=15))
client = iai_client.IaiClient(cred, 'ap-guangzhou', prof)

img = base64.b64encode(open('/app/data/chenze_ref.jpg', 'rb').read()).decode()

# 1) 建组（去掉引发序列化问题的 Tags 参数）
try:
    req = iai_models.CreateGroupRequest()
    req.GroupId = 'zemen_face'
    req.GroupName = '陈泽人脸库'
    client.CreateGroup(req)
    print('人员库已创建')
except TencentCloudSDKException as e:
    print('建组:', str(e)[:60])

# 2) 确保人员存在（账号级），有脸则跳过
try:
    req = iai_models.CreatePersonRequest()
    req.GroupId = 'zemen_face'
    req.PersonId = 'chenze'
    req.PersonName = '陈泽'
    req.Image = img
    client.CreatePerson(req)
    print('人员已创建并注册人脸')
except TencentCloudSDKException as e:
    em = str(e)
    if 'exist' in em.lower():
        print('人员已存在（脸已在库或稍后补）')
    else:
        print('建人异常:', em[:80])

# 3) 自测：用参考图搜索本库（应命中 chenze 高分）
try:
    req = iai_models.SearchFacesRequest()
    req.GroupIds = ['zemen_face']
    req.MaxFaceNum = 1
    req.Image = img
    resp = client.SearchFaces(req)
    hit = False
    for res in (resp.Results or []):
        for cand in (res.Candidates or []):
            print(f'自测命中: {cand.PersonId} Score={cand.Score}')
            hit = True
    if not hit:
        print('自测未命中（检查人脸是否入库）')
except TencentCloudSDKException as e:
    print('自测搜索失败:', str(e)[:120])
