# 本机印前作业队列（Python + SQLite）

一个纯标准库实现的本机印前拼版作业队列。多个工作进程并发执行模拟拼版转换，
预检（`preflight`）和打样（`proof`）作为两个可独立启停、独立配额的接收端。

- 队列状态、领取资格、交付进度和事件全部持久化在 SQLite。
- 队列服务是一个本机 HTTP 进程；worker/receiver 通过标准库 HTTP 客户端访问。
- 作业完成后，**同一份产物**在同一个数据库事务中对所有选中接收端开放。
- 接收端把产物原子写入自己的本地收件箱、校验 SHA-256 和 fsync 后才确认。
- 领取资格带令牌和代次；到期后其他进程可接手，旧进程的迟到提交会被拒绝。
- 每个接收端可单独设置“未确认结果份数上限”；满额时作业等待并释放 worker。
- 队列服务重启后恢复作业、交付确认进度和已保存产物，已完成作业直接继续交付。
- 自带 7 个 SQLite 核心测试和 1 套真实多进程端到端测试；一条命令约 9 秒跑完。

> 本项目中的“拼版转换”是可运行的本地模拟器：它根据作业清单生成带版面、
> 页格、裁切标记和作业信息的最小合法 PDF，不依赖商业 RIP 或外部服务。

## 一条命令运行全部测试

```bash
cd /workspace/prepress-queue
./run_all.sh

# 或在 /workspace 下使用便捷包装脚本
/workspace/run_all.sh
```

也可以：

```bash
python3 run_all.py
# 或只跑端到端
python3 -I -u scripts/run_e2e.py
```

`./run_all.sh` 会自动：

1. 运行 `tests/test_queue.py` 的 7 个核心测试；
2. 在临时目录启动队列服务；
3. 启动多个真实 worker、预检/打样 receiver；
4. 跑完 5 个端到端场景并输出每项 `[PASS]`；
5. 自动停止测试进程并保留日志和产物目录。

最近一次本机运行结果：**7 个单元测试通过，端到端 5 个场景、58 项断言全部通过，总耗时约 9 秒**，
远低于 80 秒要求。测试目录形如：

```text
.runtime/e2e/<YYYYMMDD-HHMMSS>-pid<pid>/
├── queue.db
├── artifacts/<job_id>/imposed_<job_id>.pdf
├── inboxes/{preflight,proof}/
└── logs/*.log
```

端到端覆盖：

| 要求 | 测试场景 | 关键断言 |
| --- | --- | --- |
| 正常交付 | `正常双端交付` | 两端各得到同一 SHA-256 的 PDF，收件箱各只有一份 |
| 超时接手 | `超时领取资格到期接手` | 旧 lease 到期后新 worker 接手；旧 worker 409 提交被拒，队列记录 `job_takeover`/`submit_rejected` |
| 慢接收端 | `慢接收端、单端配额与其他端推进` | 慢 receiver 的 claimed 交付占满 proof=1；第二个 proof 作业 `waiting_quota` 且 worker 退出；preflight 作业仍完成；确认后补发 |
| 接收端启停 | `预检/打样端点分别启停` | `proof` 停用后双端作业等待；重新启用后同产物开放两端；两个 `--once` receiver 分别确认 |
| 进程重启 | `队列服务重启与确认进度恢复` | 重启同一 SQLite；预检已确认进度保留，打样仍 available；新 receiver 从已保存产物领取并确认 |
| 并发配额 | `test_concurrent_completions_respect_per_endpoint_quota` | 6 个线程并发提交、cap=2；事务保证最多 2 份未确认，后续确认/补发最终全部完成 |

## 目录结构

```text
prepress-queue/
├── run_all.sh                  # 一条命令运行全部测试
├── run_all.py                  # 单元测试 + 端到端编排
├── queue_server.py             # 可启动的队列 HTTP/SQLite 服务
├── worker.py                   # 拼版转换工作进程入口
├── receiver.py                 # 预检/打样接收程序入口
├── qctl.py                      # 命令行控制工具
├── simulate_jobs.py             # 提交 examples/jobs 下的本地模拟作业
├── start_local.sh               # 启动持久演示环境（服务+2 worker+2 receiver）
├── stop_local.sh                # 停止上述全部组件
├── start_receiver.sh            # 单独启动一个接收端
├── stop_receiver.sh             # 单独停止一个接收端
├── Makefile
├── prepress_queue/
│   ├── db.py                    # SQLite schema、事务、租约、配额、状态机
│   ├── server.py                # HTTP API 和后台名额发布泵
│   ├── client.py                # worker/receiver/CLI 使用的 HTTP 客户端
│   ├── worker.py                # 领取/续期/转换/提交循环
│   ├── receiver.py              # 领取/落盘/校验/确认循环
│   ├── cli.py                   # qctl 子命令
│   └── imposition.py            # 纯标准库模拟拼版 PDF 生成
├── examples/jobs/*.json         # 本地模拟作业清单
├── examples/source/*.txt        # 模拟原始输入占位文件
├── tests/test_queue.py          # SQLite 核心自动化测试
├── scripts/run_e2e.py          # 真实多进程端到端测试
└── docs/OPERATIONS.md           # 更详细的运行手册
```

## 启动持久演示环境

```bash
cd /workspace/prepress-queue

# 默认端口 8765，数据在 .runtime/local/
./start_local.sh

# 提交三个内置模拟作业（双端、仅预检、仅打样）
python3 simulate_jobs.py

# 查看总览、作业和事件
python3 qctl.py --server http://127.0.0.1:8765 overview
python3 qctl.py --server http://127.0.0.1:8765 jobs
python3 qctl.py --server http://127.0.0.1:8765 events --limit 30

# 停止全部组件（数据保留）
./stop_local.sh
```

`start_local.sh` 会启动：

- 1 个 `queue_server.py`（SQLite + HTTP API + 后台配额发布）；
- 2 个 `worker.py`（`local-worker-a/b`，10 秒租约并自动续期）；
- 1 个 `receiver.py --target preflight`；
- 1 个 `receiver.py --target proof`。

PID 和日志分别在：

```text
.runtime/local/*.pid
.runtime/local/logs/*.log
.runtime/local/queue.db
.runtime/local/artifacts/
.runtime/local/inboxes/preflight/
.runtime/local/inboxes/proof/
```

也可以自定义端口和配额：

```bash
PORT=18765 PREFLIGHT_MAX=5 PROOF_MAX=1 ./start_local.sh
```

## 手动启动各组件

需要四个终端（或用 `nohup`/tmux）。

### 1. 队列服务

```bash
python3 queue_server.py \
  --db data/queue.db \
  --artifact-root data/artifacts \
  --inbox-root data/inboxes \
  --host 127.0.0.1 --port 8765 \
  --pump-interval 0.2
```

### 2. 工作进程（可启动多个）

```bash
python3 worker.py --server http://127.0.0.1:8765 --id worker-1 --lease-seconds 10
python3 worker.py --server http://127.0.0.1:8765 --id worker-2 --lease-seconds 10
```

worker 会自动按 `lease_seconds/3` 续期。若进程卡住且不续期，租约到期后，
其他 worker 的 `claim_job` 会直接接手该 `running` 作业；旧 worker 随后提交时，
服务端会以 HTTP 409 拒绝。

测试钩子：

```bash
# 领取后停滞 2.5 秒且不续期，用于复现超时接手
python3 worker.py --id stall-worker --lease-seconds 0.8 \
  --stall-seconds 2.5 --once
```

### 3. 接收程序

```bash
python3 receiver.py --server http://127.0.0.1:8765 \
  --target preflight --id receiver-preflight-1 \
  --inbox-root data/inboxes

python3 receiver.py --server http://127.0.0.1:8765 \
  --target proof --id receiver-proof-1 \
  --inbox-root data/inboxes
```

只处理一个交付后退出：

```bash
python3 receiver.py --target proof --once
```

模拟慢接收端（领取后保持资格并延迟，便于观察配额占用）：

```bash
python3 receiver.py --target proof --slow-seconds 3 --max-deliveries 1
```

## 提交作业

作业清单是 JSON。内置示例：

```json
{
  "job_id": "MY-JOB-001",
  "name": "A4 封面拼版",
  "source": "examples/source/cover_job.txt",
  "targets": ["preflight", "proof"],
  "conversion_seconds": 0.05,
  "imposition": { "sheets": 2, "columns": 2, "rows": 2, "bleed_mm": 3.0 }
}
```

提交：

```bash
python3 qctl.py submit examples/jobs/normal_both.json
```

临时覆盖接收端：

```bash
# 只送预检
python3 qctl.py submit examples/jobs/normal_both.json --targets preflight

# 只送打样，并指定 ID
python3 qctl.py submit examples/jobs/proof_only.json \
  --targets proof --job-id MY-PROOF-001
```

批量生成带唯一 ID 的模拟作业：

```bash
python3 simulate_jobs.py --repeat 3 --unique
python3 simulate_jobs.py --targets proof --unique
python3 simulate_jobs.py --jobs-dir examples/jobs/proof_only.json
```

## 接收端启停与配额

查看配置：

```bash
python3 qctl.py overview
python3 qctl.py endpoints
```

单独调整某端未确认份数上限：

```bash
python3 qctl.py set-endpoint proof --max-unacked 1
python3 qctl.py set-endpoint preflight --max-unacked 5
```

队列端开关（控制是否向该端发布**新**交付；已有 `available/claimed` 交付仍可领取）：

```bash
python3 qctl.py set-endpoint proof --disable
python3 qctl.py set-endpoint proof --enable
```

接收程序进程的独立启停：

```bash
./stop_receiver.sh proof
./start_receiver.sh proof
# 自定义实例 ID
./start_receiver.sh preflight receiver-pf-night
./stop_receiver.sh preflight
```

语义说明：

- `available`：已开放、等待接收端领取；
- `claimed`：已被某个 receiver 领取，正在下载/落盘；
- `acked`：产物已持久化到收件箱并通过哈希校验；
- “未确认份数” = `available + claimed`，`acked` 不再占配额；
- 某端达到上限后，新的双端作业或仅该端作业会进入 `waiting_quota`；
- 只选择其他有余量端的作业不受影响，仍可完成和交付；
- receiver 确认后，服务端立即调用名额发布；后台泵也会周期重试。

## 持久化、重启与幂等

所有关键状态都在 SQLite：

- `jobs`：作业清单、状态、当前 worker 租约、代次、尝试次数、产物路径/哈希；
- `deliveries`：每个 `(job_id, target)` 唯一一条交付记录及 receiver 租约/确认信息；
- `endpoint_config`：每端开关、配额、租约时长；
- `events`：提交、领取、接手、等待、开放、确认、拒绝等审计事件。

重启队列服务时使用相同的 `--db/--artifact-root/--inbox-root`：

```bash
# 停止（Ctrl-C 或 ./stop_local.sh）后，用相同参数再次启动
python3 queue_server.py --db .runtime/local/queue.db \
  --artifact-root .runtime/local/artifacts \
  --inbox-root .runtime/local/inboxes --port 8765
```

重启后：

- 已接收作业仍在；
- 各端 `acked` 进度和收件箱路径保留；
- `completed` 作业不会重新转换，接收端继续从 `artifact_path` 下载同一份产物；
- 未确认交付仍可领取；过期的 receiver/worker 租约可被新进程接手；
- 每个作业在每个端的收件箱使用固定文件名
  `<job_id>__<artifact_name>`，配合 `UNIQUE(job_id,target)` 和 SHA-256 校验，
  崩溃重跑不会产生第二份可用产物。

## HTTP API（便于集成）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 健康检查 |
| POST | `/api/jobs` | 提交作业清单 |
| GET | `/api/jobs/<id>` | 查询作业 |
| GET | `/api/jobs?status=...` | 列出作业 |
| GET | `/api/overview` | 作业/端点/配额总览 |
| GET/POST | `/api/endpoints`、`/api/endpoints/<target>` | 查询/修改端点 |
| POST | `/api/workers/claim` | worker 领取新作业或接手过期作业 |
| POST | `/api/jobs/<id>/renew` | worker 续期 |
| PUT | `/api/jobs/<id>/artifact` | worker 上传产物（带租约头） |
| POST | `/api/receivers/claim` | receiver 领取交付 |
| GET | `/api/deliveries/<id>/artifact` | 下载产物（Bearer lease token） |
| POST | `/api/deliveries/<id>/ack` | 确认已落盘产物 |
| POST | `/api/deliveries/<id>/renew` | receiver 续期 |
| GET | `/api/deliveries` | 查询交付 |
| GET | `/api/events` | 审计事件 |
| POST | `/api/pump` | 手动触发等待名额发布 |

worker 提交产物时使用请求头：

```text
X-Worker-Id: worker-1
X-Lease-Token: <claim 返回的令牌>
X-Artifact-Name: imposed_JOB-001.pdf
X-Sha256: <上传字节的 SHA-256>
```

## 自动化测试

```bash
# 核心测试（约 1 秒）
python3 -m unittest discover -s tests -v

# 真实进程 E2E（约 8 秒）
python3 -I -u scripts/run_e2e.py

# 一条命令全部测试
./run_all.sh
```

核心测试还直接覆盖了 6 线程并发提交和 `max_unacked=2` 的配额事务，
确保“并发完成作业时也遵守每端上限”。

## 常见问题

- **端口被占用**：演示环境使用 `PORT=18765 ./start_local.sh`；手动启动用 `--port`。
- **想看进程日志**：`.runtime/local/logs/` 或 `.runtime/e2e/<最新目录>/logs/`。
- **想清空演示数据**：`./stop_local.sh` 后执行 `rm -rf .runtime/local`；
  直接运行默认命令时数据在 `data/`。
- **测试为什么会创建很多进程**：E2E 故意启动真实子进程验证多进程竞争和重启，
  结束后会自动 terminate/kill 所有测试进程。
- **是否需要联网或第三方依赖**：不需要。
