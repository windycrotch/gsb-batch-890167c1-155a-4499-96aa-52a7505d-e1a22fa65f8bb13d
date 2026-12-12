# 频道断线结算与迁移交接：终态收敛

本文档描述玩家**正常下线、主动切频道/进商城迁移、异常断连**三种入口如何收敛到
同一个终态，以及验收样例与耗时/内存预算的测量方式。

相关代码：

- `channel/lifecycle.go` — 与存储无关的收敛内核：`DepartureCoordinator`、Saga
  状态机、每角色 FIFO 串行、失败重试、延迟记录器、内存样例存储 `MemoryLifecycleStore`。
- `channel/lifecycle_store_db.go` — 生产 MySQL 适配器（带属主守卫的 compare-and-swap）。
- `channel/server.go` — `Server.ClientDisconnected` 入口与内核接线。
- `channel/handlers_client.go` — 切频道/进商城迁移的创建与“迁移落空”交错处理。
- `cashshop/server.go` — 商城断连复用同一内核（`OwnerCashShop` 作用域）。
- `login/server.go`、`common/pending_migration.go` — 登录服断连去重与账号状态重试对账。
- `mnet/client.go` — 单个连接的 `MEClientDisconnect` 事件至多投递一次。
- `world/server.go`、`world/handlers.go` — 世界服按属主仲裁，丢弃旧频道的过期离线通知。
- `channel/disconnect_convergence_test.go`、`channel/disconnect_budget_test.go` — 验收入口。
- `cmd/disconnectlab` — 可重复运行的本地样例程序。
- `scripts/verify-disconnect.ps1` / `scripts/verify-disconnect.sh` — 一键验证脚本。

## 1. 终态定义

一个角色的一次离开完成后，以下四处必须同时成立（或明确属于“迁移进行中”的交接态）：

1. 频道/商城内存注册表（`Players`）中不再有该连接与角色；
2. 数据库 `characters`：`channelID=-1, migrationID=-1, inCashShop=0`，
   且该角色的 `pending_migrations` 已清理；
3. 账号 `accounts.isLogedIn=0`，登录服再次登录不会收到 `AlreadyOnline`；
4. 世界服收到且仅收到一次该角色的离线通知，各频道的好友/公会/队伍状态转为离线；
   迁移场景下世界服记录的属主更新为目标频道，旧频道的过期离线通知被丢弃。

迁移是**预期交接**，不是掉线：旧频道只做角色快照存档（save-only），
不清 `channelID/migrationID`、不解锁账号、不发世界服离线；目标频道消费
`pending_migrations` nonce 后把角色登记到新频道并发送 `ChannelPlayerConnect(changeChannel=true)`，
世界服据此更换属主。

## 2. 结算 Saga 与顺序保证

`DepartureCoordinator.settle` 对每个角色维护一个 FIFO worker（同角色请求串行，
不同角色并发）。完整结算（正常下线/异常断连/迁移落空）严格按以下顺序执行：

```
Save 角色快照（失败无限重试，指数退避，上限 1s）
  → 读取 Presence（失败重试）
  → ClearPresence：带属主条件的 UPDATE（compare-and-swap）
       普通断连: ... WHERE ID=? AND channelID=<本频道> AND migrationID=-1
       迁移落空: ... WHERE ID=? AND channelID=<本频道> AND migrationID<>-1
       商城:     ... WHERE ID=? AND inCashShop=1
  → ReconcileAccount：仅当该账号没有任何活跃角色/迁移时才置 isLogedIn=0
  → NotifyWorldOffline（仅在 clear 实际命中一行后调用一次）
```

关键不变量：

- **存档未成功，不解锁、不通知世界服**（Save 是第一步且无限重试）。
- **clear 的 CAS 未命中**（角色已被目标频道/新会话接管）时，跳过账号解锁与世界服
  离线通知，结果记为 `superseded`。这保证旧频道的迟到结算不会覆盖新频道在线状态。
- 重复断连通知在三个层面被收敛：
  1. `mnet.client` 用 `disconnectOnce` 保证 `SocketClose` 只产生一个断开事件；
  2. `Players.RemoveFromConn` 后重复的 `ClientDisconnected` 在查表处直接返回；
  3. 内核幂等：第二次完整结算读到 `Presence.Terminal()`，返回 `already-terminal`，
     不再产生通知。
- 断连与迁移交错时，同角色请求在同一 FIFO worker 上按到达顺序执行
  （迁移 save-only 在前，迁移落空的 abort 完整结算在后），终态唯一。
- 数据库暂时不可用时，每一步都以退避重试直到成功；账号不会被永久锁死，
  恢复后自动补齐。测试用 `MemoryLifecycleStore.SetDBDown(true/false)` 与
  `FailNextN(n)` 精确构造故障。

世界服侧还有一道独立仲裁：`world.Server.online[charID]` 记录最近一次
`ChannelPlayerConnect` 的发送方属主；`ChannelPlayerDisconnect` 到达时若发送连接
不是当前属主（旧频道迟到通知），整包丢弃，不再向各频道转发、不改队伍状态。
世界服重启后注册表为空时 fail-open，保持历史行为。

## 3. 性能与内存预算（测量方式）

预算针对**频道主循环不被结算阻塞**以及 200 连接同时断开的爆发场景：

| 指标 | 预算 | 测量方法 |
| --- | --- | --- |
| 单次断线结算延迟 P95 | ≤ 50ms | 200 个并发 Full 请求，记录 `Submit` 到 `Future` 完成的耗时，取最近秩 P95/P99 |
| 单次断线结算延迟 P99 | ≤ 200ms | 同上 |
| 主循环单次派发排队延迟 P99 | ≤ 100ms | 200 个生产者 goroutine 同时向容量 200 的队列投递断开任务并打时间戳，单消费者按 `processEvent` 形态执行同步清理 + `Submit`，测量“入队时间戳→消费者开始” |
| 200 连接断开后收敛时间 | ≤ 5s | 从批量 Submit 到 200 个 Future 全部 `settled` 的墙钟时间，并逐角色断言终态/可登录/通知数 |
| 进程常驻内存增长 | ≤ 64MB | 爆发前后各 `runtime.GC()` 两次，用 Win32 `GetProcessMemoryInfo`（Windows）或 `/proc/self/statm`（Linux）读 RSS 差值；同时打印 `MemStats.HeapAlloc/Sys` 差值 |

内存样例存储对每次存储操作模拟约 0.5ms 往返延迟（`MemoryLifecycleStore.OpDelay`），
使结算延迟测量反映真实 Saga 的多步 I/O 形态；生产环境同一 Saga 跑在
`common.DB`（本地 MySQL 通常为亚毫秒~数毫秒/语句）之上，且全部在主循环外的
per-character worker 中执行。`Submit` 本身只有 mutex + map + channel 发送，
不做任何 I/O，因此频道 `processEvent` 主循环的单次派发成本是微秒级。

### 运行验收入口

```powershell
# 1) 题面指定的两个探针（可反复运行，确定性、无需 MySQL/NX）
go test ./channel -run TestDisconnectConvergence -count=1 -v
go test ./channel -run TestDisconnectBudget      -count=1 -v

# 2) 一键脚本（构建 + 全量测试 + 探针重复 + 本地样例）
scripts\verify-disconnect.ps1

# 3) 独立样例程序：六个场景 + BUDGET_REPORT，失败时退出码非 0
go run ./cmd/disconnectlab
go run ./cmd/disconnectlab -scenario=db
go run ./cmd/disconnectlab -concurrency=200 -op-delay=1ms
```

Linux/macOS：

```bash
go test ./channel -run TestDisconnectConvergence -count=1 -v
go test ./channel -run TestDisconnectBudget -count=1 -v
./scripts/verify-disconnect.sh
go run ./cmd/disconnectlab
```

`TestDisconnectBudget -v` 会打印形如下面的报告并在超阈值时 `t.Fatal/Error`：

```text
BUDGET_REPORT scenario=200_concurrent_disconnects
  settlement_latency_ms p50=... p95=... p99=... limits p95<=50 p99<=200
  dispatch_queue_delay_ms p50=... p95=... p99=... limit_p99<=100 ...
  convergence_wall_ms=... limit<=5000
  memory rss_before_mb=... rss_after_mb=... rss_growth_mb=... limit_growth_mb=64
BUDGET_RESULT PASS: all latency, convergence and memory budgets met
```

### 用真实 MySQL 复测生产适配器（可选）

内核与样例存储是确定性的；若要用真实 MySQL 验证 `dbLifecycleStore` 的 SQL 守卫，
启动仓库 `docker-compose.yml` 中的 MySQL 并导入 `sql/maplestory.sql` 与
`sql/2026-05-01_add_pending_migrations.sql`，然后设置 DSN 运行 gated 集成测试
（未设置环境变量时自动 skip，不影响 `go test ./...`）：

```powershell
$env:VALHALLA_TEST_MYSQL_DSN="root:maplestory@tcp(127.0.0.1:3306)/maplestory?parseTime=true"
go test ./channel -run TestDBLifecycleStoreMySQL -count=1 -v
```

该测试会创建带唯一后缀的账号/角色行，覆盖真实 SQL 下的普通下线、迁移 save-only、
目标认领后旧频道过期结算被 CAS 拒绝、迁移落空 abort 四条路径，并在清理时删除
测试数据。也可以直接按 README 启动 `Valhalla -type dev -config config_dev.toml`，
用客户端执行下线/切频道/拔网，观察日志中的 `[CHANNEL] created migration ...`、
`departure: ... recovered ...` 以及数据库终态：

```sql
SELECT id, accountID, channelID, migrationID, inCashShop FROM characters WHERE id=?;
SELECT accountID, isLogedIn FROM accounts WHERE accountID=?;
SELECT * FROM pending_migrations WHERE characterID=?;
```

## 4. 与原实现的主要差异

- 旧 `finalizeDisconnectAsync` 在裸 goroutine 里 `Logout()` 后无条件
  发世界离线、清 `channelID`、删迁移、解锁账号；DB 失败只打日志，账号可能永久锁死，
  且迁移与断连交错的回调分支会无守卫地把刚武装的迁移清成离线并通知世界。
- 新实现把三种入口统一到可重试、可仲裁、幂等的 Saga；迁移只存档；
  终态清理是带属主条件的 CAS；解锁走账号级对账；世界通知只在 CAS 命中后发一次。
- 断开事件在 `mnet` 层去重；登录服断连改用会话去重 + 异步重试对账，
  迁移中的登录连接不再解锁账号。
- 世界服新增属主注册表，丢弃旧频道过期离线包。
- 新增两个题面指定测试入口、独立样例程序、测量脚本与本文档。
