# 战报接口拆分需求（公共主体 + 个人榜单）

- 日期：2026-12-09
- 状态：待评审（本次只出需求，不实施）
- 关联：2026-12-09 并发优化（三层缓存 / gunicorn+gevent / 图标直连官方图床）

## 1. 背景与问题

### 1.1 带宽瓶颈

服务器 2H2G3M，出口带宽 3Mbps ≈ 375KB/s。贡献榜页（`live-report/session`）是唯一热区：

```
3000 人在线 × 每 30s 轮询 = 100 请求/秒
解锁用户单次响应 gzip 后约 10~12KB
→ 1MB/s，超出口带宽约 3 倍
```

### 1.2 为什么这个接口没法用缓存

`build_session_report` 的全部输出中，**与用户相关的只有两个字段**：

| 字段 | 与用户相关的原因 |
|---|---|
| `contrib_locked` | 贡献榜广告闸（`contrib_ad_locked`）：永久免广告 > 场次已解锁 > 锁定，按 openid 判定 |
| `ranking` | 锁定用户不下发榜单（防抓包绕过，`ranking=[]`） |

其余字段（场次统计、礼物聚合、top_gifts、top_comments）对所有用户完全一致。

openid 由 `before_request` 网关按 token 定版注入 query string——**发生在 Flask 内部**，
nginx/EdgeOne 看到的 URL 对所有用户一模一样，因此：

- EdgeOne 边缘缓存：不可用（会把解锁用户的榜单发给未解锁用户，破坏广告闸）
- 源站 nginx micro-cache：不可用（同上）
- 接口内 TTL 缓存：只省了 DB 聚合（贵的部分），**响应字节仍逐用户出站**

## 2. 目标

1. 战报公共主体可被 EdgeOne 按场次边缘缓存（`Cache-Control: public, max-age=5`），
   公共部分的出站字节从"逐用户"变为"每场次每 5 秒一次"
2. 个人榜单响应压到几百字节级
3. 广告闸语义不变：未解锁用户拿不到榜单数据（防抓包绕过设计保留）
4. 老版本小程序不受影响（旧接口原样保留至新版本覆盖）
5. 前端 UI 组件零改动（数据合并发生在 fetch 层）

**非目标**：不改广告闸判定逻辑；不动 `contrib-unlock` 流程；不做数据结构重构（榜单字段保持兼容）。

## 3. 接口设计

### 3.1 `GET /api/mini-program/live-report/base`（新增，公共可缓存）

query：`session_id` 或 `live_id`（与现接口一致，**不含 openid**，网关虽会注入但不参与响应）。

返回：现接口响应**去掉** `ranking` 与 `contrib_locked` 的全部字段，新增：

```json
{
  "code": 0,
  "data": {
    ...现接口除 ranking/contrib_locked 外的全部字段...,
    "ranking_version": 1730000000
  }
}
```

- `ranking_version`：该场次榜单的版本号（用 `max(gift_message.updated_at)` 的时间戳即可），
  前端可用于判断榜单是否有更新（可选优化，首版可不实现）
- 响应头：`Cache-Control: public, max-age=5`
- 服务端实现：复用现有 `_session_report_cache`（key=场次ID，TTL 5s），零新增查询

### 3.2 `GET /api/mini-program/live-report/ranking`（新增，按用户、禁缓存）

query：`session_id`（必填）。openid 由网关注入。

返回：

```json
{
  "code": 0,
  "data": {
    "session_id": 1294,
    "contrib_locked": false,
    "ranking": [ ...现接口 ranking 数组原样... ]
  }
}
```

- 锁定用户：`contrib_locked=true, ranking=[]`（与现接口语义一致，防抓包绕过不变）
- 响应头：`Cache-Control: no-store`
- 实现：内部复用同一份 `_session_report_cache` 的聚合结果取 ranking，**不做第二次 DB 聚合**；
  每请求额外开销 = 1 次 DB 场次查询 + 2 次 kv 闸门查询（与现接口相同量级）

### 3.3 旧接口 `GET /api/mini-program/live-report/session`

**原样保留，不改动**。承担：
- 未升级到新版本的小程序用户（发版后仍有长尾存量）
- 回滚兜底

观察新版覆盖率后（可通过 nginx 日志统计新旧路径请求比），再决定是否在远期版本收缩其 TTL 缓存。

### 3.4 nginx / EdgeOne 缓存规则变更

`/www/server/panel/vhost/nginx/proxy/api.czlive.top/zz_dy_micro_cache.conf` 白名单新增：

```
location = /api/mini-program/live-report/base   # 5s micro-cache（同现有 _dy_cache_params.conf）
```

`/ranking` 不加白名单（`Cache-Control: no-store` 由应用下发，EdgeOne/浏览器均不缓存）。

## 4. 前端改动（`pages/live_session_detail/live_session_detail.js`）

### 4.1 fetchReport 改造

```js
// 现状：一次请求拿全部
get('/api/mini-program/live-report/session', params)

// 改为：并行两请求，合并为现有 report 结构后再 setData
Promise.all([
  get('/api/mini-program/live-report/base', params),
  get('/api/mini-program/live-report/ranking',
      { session_id: this.data.sessionId }).catch(() => null),
]).then(([base, rk]) => {
  const report = { ...base, contrib_locked: rk ? rk.contrib_locked : true, ranking: rk ? rk.ranking : [] };
  // ↓ 以下与现有代码完全一致（setData / 30s 轮询），UI 组件零改动
});
```

- ranking 请求失败时降级为 `contrib_locked=true, ranking=[]`（页面正常渲染，仅榜单隐藏）
- 解锁流程不变：`contrib-unlock` 成功后 → 只重拉 `ranking`（比现在重拉全量更快）

### 4.2 需同步核查的点（实施时逐项确认）

- `onShow` 恢复轮询逻辑对新请求结构的适配
- 30s 轮询 timer 里两个请求的竞态（并发返回顺序）——以 base 的 session_id 为准
- `gift_collect_off` 等字段在 base 中下发，UI 无感知

## 5. 带宽收益测算

| 场景 | 现状 | 拆分后 |
|---|---|---|
| 公共主体（10KB 级） | 逐用户出站 | EdgeOne 按场次缓存，每 5s 回源一次 |
| 个人榜单（0.3~0.5KB） | — | 逐用户出站 |
| **3000 人 × 30s** | ~1MB/s ❌ | **~16KB/s** ✅（base 100rps→穿透极小 + ranking 100×0.4KB） |

> 按 375KB/s 出口计算，拆分后战报页可承载的并发人数上限提升约 20 倍，
> 3Mbps 不升级即可覆盖数千人在线。

## 6. 实施步骤

1. **后端**：新增 `base` / `ranking` 两个路由（复用 `_session_report_cache`），旧接口不动；
   nginx 白名单加 `base`；部署 + 验证（含 EdgeOne HIT 验证）；提交推送
2. **前端**：`fetchReport` 拆两请求合并；开发者工具真机自检以下场景：
   - 非广告房间：榜单正常
   - 广告房间未解锁：榜单隐藏 + 解锁引导（现状文案）
   - 广告房间看完广告解锁：仅重拉 ranking，榜单立现
   - 已下播场次、无礼物场次（ranking 空）、断网（ranking 降级）
3. **发版**：随下次版本发布
4. **观察**：发版一周后统计新旧接口流量比，确认老版本长尾衰减
5. **远期（可选）**：老版本覆盖率趋零后，将旧接口纳入与 base 相同的缓存策略

## 7. 回滚方案

- 后端：`git revert` + 容器重启（旧接口全程未动，前端行为退回单请求）
- 前端：小程序版本回退（后台版本管理）
- nginx：白名单删一行 reload

## 8. 验收清单

- [ ] `base` 响应不含 `ranking`/`contrib_locked`，响应头带 `Cache-Control: public, max-age=5`
- [ ] EdgeOne 对 `base` 出现 `EO-Cache-Status: HIT`
- [ ] `ranking` 响应带 `Cache-Control: no-store`，EdgeOne 恒 MISS
- [ ] 广告房间：未解锁无榜单数据（抓包验证不可绕过）、解锁后榜单立现
- [ ] 非广告房间、已下播场次、空榜单场次 UI 正常
- [ ] `ranking` 请求失败时页面降级渲染不白屏
- [ ] 旧接口（老版本小程序）行为与上线前一致
- [ ] 抓包对比：单次页面刷新的出站字节从 ~12KB 降至 <1KB
