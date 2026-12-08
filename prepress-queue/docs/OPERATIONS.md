# 运行手册

本手册补充 `README.md`，面向需要长期运行、重启恢复或排查问题的使用者。

## 1. 进程组成

| 组件 | 入口 | 数量 | 职责 |
| --- | --- | --- | --- |
| 队列服务 | `queue_server.py` | 1（可重启） | 托管 SQLite、HTTP API、后台名额发布泵 |
| 工作进程 | `worker.py` | 多个 | 领取作业、续期、执行拼版模拟、上传产物 |
| 预检接收端 | `receiver.py --target preflight` | 多个 | 领取预检交付、写入预检收件箱、确认 |
| 打样接收端 | `receiver.py --target proof` | 多个 | 领取打样交付、写入打样收件箱、确认 |
| 控制工具 | `qctl.py` / `simulate_jobs.py` | 按需 | 提交、查询、配置端点和查看事件 |

所有进程都只依赖 Python 标准库。队列服务默认监听 `127.0.0.1:8765`，
不对外暴露；如需远程访问，应自行放在可信网络或反向代理之后。

## 2. 推荐启动顺序

```bash
# 终端 1：队列服务
python3 queue_server.py --port 8765

# 终端 2/3：工作进程
python3 worker.py --id worker-1
python3 worker.py --id worker-2

# 终端 4/5：接收端
python3 receiver.py --target preflight
python3 receiver.py --target proof
```

或直接使用：

```bash
./start_local.sh
```

`start_local.sh` 会把 PID 写入 `.runtime/local/*.pid`，日志写入
`.runtime/local/logs/`。

## 3. 作业状态机

```text
提交 create_job
   │
   ▼
 queued ──worker claim──► running（持有 lease_token / generation / expires_at）
   │                           │
   │                           ├── 续期成功：延长 lease_expires_at
   │                           ├── 租约到期：其他 worker 可 claim 并接手
   │                           └── submit_artifact（必须持有当前有效租约）
   │
   ├── 所有选中端均 enabled 且有名额
   │       └── 同一事务插入全部 deliveries
   │             └── job = completed；deliveries = available
   │
   └── 某端停用或未确认份数达到上限
           └── job = waiting_quota；worker 租约清空（进程被释放）
                 │
                 ├── receiver ack 释放该端名额
                 ├── qctl set-endpoint --enable
                 └── 后台 pump / 领取操作触发 publish_waiting_jobs
                       └── 条件满足后用已保存 artifact 直接发布 deliveries
```

交付状态：

```text
available ──receiver claim──► claimed ──落盘+SHA256+fsync+ack──► acked
                                │
                                └── lease 到期后可被另一个 receiver 接手
```

配额计数始终是 `available + claimed`。因此，即使 receiver 已经领取但还在
慢速落盘，该份结果仍占用配额。

## 4. 接收端确认的持久性顺序

接收程序对每份交付执行：

1. 通过当前 delivery lease 下载产物；
2. 写入 `inbox/<target>/.tmp/<delivery-id>.<uuid>.part`；
3. 流式计算 SHA-256、检查大小和队列记录的哈希；
4. `flush + fsync` 临时文件；
5. `os.replace` 到固定文件名
   `<job_id>__<artifact_name>`；
6. `fsync` 收件箱目录；
7. 调用 ack，提交收件箱绝对路径和实际 SHA-256。

服务端在 ack 事务中再次校验 receiver、token、租约有效期和产物哈希，并检查
`inbox_path` 位于配置的收件箱根目录内且文件存在。只有事务提交后，该交付才变为
`acked`，随后触发等待作业发布。

如果接收程序在第 5 步之后、第 7 步之前退出，重启后再次领取到同一交付
（租约过期后可接手）时，会发现固定文件已存在且哈希正确，于是跳过下载并补确认。
数据库的 `UNIQUE(job_id, target)` 和固定文件名保证每端每个作业只有一份可用产物。

## 5. 重启与恢复

### 重启队列服务

使用完全相同的参数重启 `queue_server.py` 即可。SQLite 中已经提交的数据不会丢失。
服务启动后，后台 pump 每 `--pump-interval` 秒扫描 `waiting_quota` 作业。

注意：重启队列服务不会清除仍在有效期内的 worker/receiver 租约。若对应进程也已
死亡，租约到期后其他进程可以接手；若原进程仍存活，它可以继续续期和提交。

### 重启 worker

直接重新启动 `worker.py --id <新ID或原ID>`。未完成作业在租约到期前仍属于旧
worker；到期后新 worker 会接手。提交接口只认数据库中的当前 token，因此旧进程
即使恢复并迟到提交，也会收到 `409 LeaseInvalidError`。

### 重启 receiver

重新启动 `receiver.py --target <target>`。它会领取该端最早的 `available`
或已过期 `claimed` 交付。已落盘文件通过固定路径和哈希幂等复用。

### 备份

在低峰期停止队列服务后，复制以下内容即可得到一致快照：

```text
queue.db
queue.db-wal / queue.db-shm（若存在）
artifacts/
inboxes/
```

仅复制 `queue.db` 也能恢复元数据；但若要继续交付已完成作业，必须同时保留
`artifacts/` 中的产物文件。

## 6. 常见运维操作

### 查看当前积压和配额

```bash
python3 qctl.py overview
python3 qctl.py jobs --status waiting_quota
python3 qctl.py deliveries --target proof --status claimed
python3 qctl.py events --limit 100
```

### 临时停止打样接收

```bash
./stop_receiver.sh proof
# 或在队列层面禁止向 proof 发布新交付
python3 qctl.py set-endpoint proof --disable
```

恢复：

```bash
python3 qctl.py set-endpoint proof --enable
./start_receiver.sh proof
```

### 调整 proof 上限为 1

```bash
python3 qctl.py set-endpoint proof --max-unacked 1
```

该配置立即生效。已存在的未确认交付仍计数；若当前已经超过新上限，队列不会发布
新交付，直到确认数下降。

### 手工触发等待发布

```bash
python3 - <<'PY'
from prepress_queue.client import QueueClient
c = QueueClient("http://127.0.0.1:8765")
print(c.request_json("POST", "/api/pump"))
PY
```

通常不需要，因为 ack 和后台泵会自动触发。

## 7. 测试与验收

```bash
./run_all.sh
```

该命令在隔离临时目录中启动全部组件，不影响 `.runtime/local` 的演示数据。
若在资源受限环境中运行较慢，可重新执行；端到端场景中的等待都带超时和轮询，
固定等待只有超时场景中的租约边界和慢接收延迟，整套测试通常在 10 秒左右完成。

单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 -I -u scripts/run_e2e.py
```

## 8. 故障排查

| 现象 | 检查 | 处理 |
| --- | --- | --- |
| `Connection refused` | 队列服务是否启动、端口是否正确 | 启动 `queue_server.py` 或 `./start_local.sh` |
| worker 一直不提交 | 查看 `logs/worker-*.log`、作业 `lease_owner/lease_expires_at` | 确认转换钩子耗时；正常 worker 会自动续期 |
| 提交返回 409 | 租约已被接手或过期 | 旧 worker 应放弃；新持有者负责提交 |
| 作业长期 `waiting_quota` | `waiting_reason` 和端点配额/开关 | 启动对应 receiver、确认积压、调大上限或启用端点 |
| receiver 确认返回 400 | inbox 路径不在根目录、文件不存在或哈希不符 | 使用项目 `receiver.py`；检查 `--inbox-root` 是否与服务一致 |
| 端口冲突 | `ss -ltnp | grep 8765` | 使用 `PORT=` 或 `--port` |
| 测试残留进程 | `ps -ef | grep prepress-queue` | `./stop_local.sh`；E2E 正常会自动清理 |
