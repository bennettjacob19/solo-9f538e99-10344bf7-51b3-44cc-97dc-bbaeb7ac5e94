# EndpointSlice 选路演练：发布入口 → Kubernetes Service 的 Ready 后端

用 FastAPI 搭的单 Service 演练环境，模拟「发布入口把工单交给 Service 的就绪后端」这一链路，
重点演练 EndpointSlice 分片、Watch 断线续接、410 重列，以及**重列期间选路到期 503 且事后不补发**；
实收核对（查记录 / 清空记录）与 EndpointSlice 名单解耦，按**两端确认制**清空。

## 组件

| 组件 | 模块 | 职责 |
| --- | --- | --- |
| `mock-apiserver` | `app/mock_apiserver.py` | 模拟 kube-apiserver 的 EndpointSlice List/Watch；支持改分片、断 Watch、触发 410、拖慢重列 |
| `backend-a` / `backend-b` | `app/backend.py` | 两个真实 HTTP 后端，各自落库实收工单，提供 `/records` 查询、按水位清空与故障注入 |
| `gateway`（发布入口） | `app/gateway.py` + `app/tracker.py` + `app/purge.py` | 维护分片名单、选路转发、重列闸门、503 不补发；实收核对与两端确认制清空 |
| 演练网页 | `static/index.html` | 改分片 / 断 Watch / 触发 410 + 延迟 / 试单 / 查看与清空后端实收 |

## 核心语义（与 K8s 行为对齐）

1. **端点身份 = (IP, port)**。同一 `(IP, port)` 出现在多个分片只算一个端点；
   在**任一分片** Ready，合并名单里就是 Ready，可以接单（见 `tracker.py` 的 `_parse_slice` / `_recompute_ready_locked`）。
2. **先 List 后 Watch**。List 拿到完整分片名单与最新 `resourceVersion`（RV），再从该 RV 开 Watch。
3. **断线从最后已应用的 RV 续接，不重列**。Watch 流断开（含模拟断网、半开连接看门狗）后，
   用 tracker 内存里「最后一个已成功应用事件」的 RV 重新 Watch，期间积压事件由 mock 的 history 回放。
4. **410 立即重列**。RV 过期（`trigger-410` 或 reset）后，下一次 Watch 收到 HTTP 410，
   tracker 放弃增量、重新走完整 List；重列期间 `relisting=true` 且清掉「名单可用」信号。
5. **重列期间新单等完整名单，到期 503，绝不补发**。
   工单在网关只活到选路结束：等名单超时直接 503，单据内容不缓存、不入队，重列完成后也不会重发。
6. **已转发的工单照常等回执**。选路完成后转发动作不受重列影响，后端慢处理时网关一直等响应（测试 T6）。
7. **RV 单调递增**。mock 的全局 RV 只增不减，reset 也不回零，并把旧 RV 标记为 Gone，避免跨纪元错读历史。
8. **实收核对与名单解耦，清空两端确认制**。
   网关持有固定的演练后端名单（`BACKEND_TARGETS`），查实收、清空都以它为准——
   后端即使被从 EndpointSlice 摘下，网页照样查到它已收的工单；查不到的标「暂不可查」。
   清空实收 = 一个会话：每个后端首次联系上时固定水位（`max_seq`），之后每次（重）试都按
   `upto_seq=水位` 幂等清空；**两端都确认才报完成**，任一端失联或回执丢失都会挂在
   「未确认」里，恢复后用同一水位续办——无论续办几次，清空生效后到达的新单一律保留。
   清空期间工单照常转发，互不影响。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网页：     http://localhost:8080/
# mock API： http://localhost:18080/  （仅排障用）
```

四个服务共用一个镜像，靠启动命令区分；gateway `dep_on` 另外三个服务的 healthcheck 通过后才启动。

### 网页推荐演练路径

1. 打开 `http://localhost:8080/`，确认①区两个 Ready 端点、状态「名单已同步」。
2. **跨分片摘除**：②区把同一后端地址同时写进 `orders-shard-0` / `orders-shard-1`，
   观察合并名单只有一个端点；删掉其中一个分片仍可接单，两个都删则试单返回 503。
3. **断线续接**：③区「断开 Watch」，观察④区日志「从 RV=x 续接」，RV 持续推进、不重列。
4. **重列到期 503**：③区把重列延迟设为 8 秒 → 点「触发 410」→ 立刻在④区提交一个
   选路时限 2 秒的工单，约 2 秒后收到 503；等重列完成后看⑤区，该单号从未出现在任何后端。
5. **已转发单不受影响**：④区后端处理延迟填 3 秒，提交后立刻触发 410，工单仍正常拿到 200 回执。
6. **摘除后核对实收**：②区「一键摘除 B」→ ⑤区 B 标「已摘除」但实收仍可查 →
   点「清空全部实收」，两端确认后才报完成 → 把 B 加回名单，旧单不会复活。
7. **清空中断续办**：清空期间停掉某个后端（或对其注入 `fail_reset` 故障）→ ⑤区标出
   「未确认」的一端，清空按钮变成「继续清空」→ 期间④区试单照常转发 → 恢复该后端后点
   「继续清空」，会话完成，且挂起期间新到的单都还在。

### 后端故障注入（演练清空中断用）

每个后端提供 `GET/POST /fault`，`mode` 取：`none`（正常）、`offline`（实收接口暂不可查，
工单照常收）、`fail_reset`（清空执行失败）、`reset_then_fail`（清空已生效但回执丢失）。
该接口在 backend 进程上、不经网关代理，例如本地跑法下：

```bash
curl -X POST http://127.0.0.1:18083/fault -H 'Content-Type: application/json' -d '{"mode":"fail_reset"}'
# Docker Compose 下：docker compose exec backend-b python -c "..." 或直接 kill 容器模拟失联
```

## 本机无 Docker 时的等价跑法（本次实测使用）

```bash
# 依赖装到独立目录，不污染系统 Python
python3 -m pip install --target=/tmp/pylibs -r requirements.txt
PYLIBS=/tmp/pylibs bash scripts/run_local.sh start      # 四进程：18080 网关 / 18081 mock / 18082 A / 18083 B
PYTHONPATH=/tmp/pylibs python3 -I scripts/smoke_test.py
bash scripts/run_local.sh stop
```

## 自动化测试

`scripts/smoke_test.py` 仅用标准库，共 52 个断言，覆盖：

- T1 基线轮询：两后端轮流收单、各自实收记录正确
- T2 跨分片去重与摘除：同 `(IP,port)` 两片只算一个；摘一片仍可接单；全摘 503 且后端无记录
- T3 任一分片 Ready 即接单；全 NotReady 时 503
- T4 断 Watch 后从最后 RV 续接，断线期间变更在重连后正确应用
- T5 410 + 6 秒重列延迟：1.5 秒选路时限的工单在 ~1.5 秒拿到 503；重列完成后核对后端**从未收到**该单
- T6 已转发工单（后端慢处理 2.5 秒）在重列期间照常拿到 200 回执且后端实收
- T7 摘除 B 后实收仍可查；B 失联时 `/backends/records` 标出 error，恢复后重新可查
- T8 清空需两端确认：B 清空失败时整体报未完成、B 挂「未确认」；期间工单照常转发到 B；
  B 恢复后续办完成，旧单清掉、清空生效期间新到的单保留
- T9 清空回执丢失（`reset_then_fail`）：单端清空报未确认但 B 实际已清；续办幂等不伤新单；
  单端清空不影响另一端

## 目录

```
app/mock_apiserver.py   EndpointSlice List/Watch 模拟端 + 控制面
app/tracker.py          网关侧名单跟踪器（List/Watch/续接/410 重列/重列闸门）
app/gateway.py          FastAPI 入口：/orders、/status、控制面代理、后端记录聚合、静态页
app/purge.py            实收清空会话（两端确认制、水位固定、断点续办）
app/backend.py          记录实收工单的 HTTP 后端（含按水位清空与故障注入）
static/index.html       演练网页
scripts/smoke_test.py   端到端冒烟测试（标准库）
scripts/run_local.sh    无 Docker 时的本地四进程启停
docker-compose.yml      四服务编排
```

## 简化与边界（未做成完整 K8s）

- 只模拟 EndpointSlice 的 discovery.k8s.io/v1 List/Watch 子集，没有 informer 分页、
  bookmark、protobuf；事件历史保留最近 500 条。
- 端点端口取 slice 级 `ports`（真实 EndpointSlice 还有 endpoint 级端口覆盖，解析代码已兼容但网页不演示）。
- 转发失败（连接错误）返回 502 且同样不重试、不补发；没有实现真实 Service 的会话亲和性。
- 单 uvicorn 进程内的 asyncio 演练，不涉及多副本网关的名单一致性。
- 清空会话只存在网关内存里：网关重启会丢失未完成的会话（已确认端不会回滚，
  但未确认端需要重新发起清空，水位也重新取）。后端实收记录同样是内存态。
