# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 跨留存期重放续办

值班主任核准重放申请（如 R26，区间 18–20）时，留存侧先把每个序号定性：
`never` 从未产生（来源缺口）、`sealed` 封存暂不可读（待取证）、`available`
在库未派发（可立即领用）、`dispatched` 已派发（不可再派，只留办结凭证）。

```sh
# 登记留存事实（令 18 从未产生、19 封存暂不可读、20 在库等待）
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/stock -H 'Content-Type: application/json' -d '{"sequence":"18","state":"never"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/stock -H 'Content-Type: application/json' -d '{"sequence":"19","state":"sealed","evidence_ref":"ARC-19-A"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/stock -H 'Content-Type: application/json' -d '{"sequence":"20","state":"available"}'
# 核准尚未返回时先尝试领 20（非数字编号也可用 POST /api/dispatch/evidence/claim）
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/claim/20 -H 'Content-Type: application/json' -d '{"worker":"值班人"}'
# 核准重放：只对已存留但暂不可读的序号建立待取证项，未产生的交代来源缺口
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/requests -H 'Content-Type: application/json' -d '{"request_id":"R26","start":"18","end":"20","reason":"跨留存期重放"}'
# 补交 19 的归档证明，再用 R26 查询并领用
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/19/refile -H 'Content-Type: application/json' -d '{"sequence":"19","evidence_ref":"ARC-19-B","request_id":"R26"}'
curl http://127.0.0.1:8000/api/dispatch/evidence/requests/R26
curl -X POST http://127.0.0.1:8000/api/dispatch/evidence/requests/R26/claim -H 'Content-Type: application/json' -d '{"worker":"值班人"}'
curl http://127.0.0.1:8000/api/dispatch/evidence/20/receipt
```

核准结果写回 `replay` 模块的办结记录（`GET /api/replay`），派发凭证单列在
`办结凭证`。已派出的编号再领一律 409；归档后按原号重查只返回当时的办结凭证。
