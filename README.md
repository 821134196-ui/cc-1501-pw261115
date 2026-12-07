# colq — 列式文件查询运行时（可安全动态调整并行度）

一个最小的列式扫描运行时，演示三件事：**统计汇报**、**分区切分**、**结果提交**，
并保证：*已交给工作进程的批次，不会被另一进程重复领取*；同一个查询在运行中
可以安全地调整并行度。

## 数据与格式

`colq/format.py` 实现了一个列式分区文件：文件头 + 每列独立的数据段
（i64 定长 / str 偏移+拼接字节）。读取按 `(列, 行区间)` 寻址，查询只读
需要的列（演示查询读 `a,b`，不读 `c` —— 提交字节数 < 文件总大小，即列裁剪）。

测试数据由 `scripts/gen_data.py` 生成，**实际分布与保存的历史统计相反**：

| | part-00 | part-01..14 | part-15 |
|---|---|---|---|
| 历史统计（规划依据） | 60k | 60k | **1.5M（以为长尾在这）** |
| 实际数据 | **1.5M（真正的长尾）** | 60k | 60k |

规划器因此把空分区过度切分、把真正的长尾只切成 1 个批次 —— 这正是
运行时重切分要修复的场景。

## 架构

```
规划时（只有概略统计）            扫描后（看到真实长尾）
┌──────────────────┐   claim   ┌──────────────────────────────┐
│ coordinator      │ ────────► │ worker 进程 (python -m colq…) │
│  plan_query      │  原子领取  │  1. 打开分区 → 上报 actual_rows│
│  (est_rows 切批) │ ◄──────── │  2. 过大 → 自愿切分(原子)      │
│                  │  心跳+统计 │  3. 按 chunk 扫描, 每 2 chunk │
│  monitor 线程:   │ ────────► │     提交一个结果段(带栅栏令牌) │
│   租约过期→围栏+ │  段提交    └──────────────────────────────┘
│   余量重切为新批次
│   pending 批次重塑(并行度变化)
└──────────────────┘
协调状态全部在 SQLite (WAL) 中，多步改写都在 BEGIN IMMEDIATE 事务内。
```

### 批次状态机

```
pending ──claim(原子)──► claimed ──finish──► done | empty
                           │
                           └─ 租约过期 ──► dead（永久围栏，绝不复活）
                                           余量 [committed_upto, end)
                                           以**新批次号**重新入队
```

### 三条安全不变式

1. **领取互斥**：`claim_batch` 在 `BEGIN IMMEDIATE` 事务里 `SELECT` +
   带 `status='pending'` 守卫的 `UPDATE`，两个 worker 抢同一批次时
   SQLite 串行化写者，输家拿不到行（`rowcount!=1` → 重试下一批）。
2. **栅栏令牌**：每次领取分配 query 内递增 token；心跳、段提交、自愿切分、
   完成上报全部携带 token 并校验 `status='claimed'`。批次一旦被恢复
   （`status→'dead'`），原 worker（哪怕只是被 SIGSTOP 的假死者）之后的
   任何写入都会被拒绝 → 进程主动退出。
3. **只切"没人碰"的工作**：
   - worker 切**自己刚领到、尚未扫描**的批次（与领取同一令牌、同一事务，
     切出的余量对其他进程立即可见但此前不可领取）；
   - monitor 只重塑 **pending** 批次（事务内复查状态，被领走就跳过）；
   - 死亡 worker 的**未提交余量**从 `committed_upto`（已提交高水位）
     起切成新批次 —— 已提交段绝不重扫，未提交段绝不丢失。

因此调整并行度（`set_parallelism`，可运行中调用）只影响未分派工作，
永远是安全的。

### 统计汇报

worker 每个 chunk 上报 `rows_scanned / rows_matched / bytes_read / heartbeat`；
打开分区时上报 `actual_rows`（真实行数，覆盖概略统计）。coordinator 用
`COALESCE(actual_rows, est_rows)` 重算目标批次大小，并据此重切 pending 批次。

### 结果提交

每 2 个 chunk（32768 行）提交一个**结果段**：段文件 + 事务内
`INSERT segments (query, batch, seg_start)` 主键去重 + 推进
`committed_upto`。恢复点 = 高水位，所以被杀进程的代价只有
"已扫未提交"的那一薄片（实测 16384 行，占 0.68%）。

## 运行

```bash
python3 scripts/gen_data.py --out data          # 生成反向分布数据
python3 scripts/demo.py                          # 全部场景 + 对比表
python3 scripts/run_scenario.py --data data --runs runs --mode kill
python3 -m pytest tests/ -q                      # 单元 + 端到端测试
```

场景：`static`（不重切）/ `dynamic`（重切）/ `kill`（SIGKILL 最忙的
扫描进程）/ `zombie`（SIGSTOP 假死 → 恢复 → SIGCONT，验证围栏）。
`--bump-parallelism 1.0 12` 可在运行中把目标并行度 4→12。

## 实测结果（4 worker，2.4M 行，每 chunk 模拟 12ms IO）

```
scenario  makespan_s  matched  committed   wasted  read_MB max/avg load splits recover  valid
static         5.929    72000    2400000        0     43.2         2.50      0       0   PASS
dynamic        2.647    72000    2400000        0     43.2         1.02      1       0   PASS
kill           3.226    72000    2400000    16384     43.2         1.33      1       1   PASS
zombie         2.834    72000    2400000    16384     43.2         1.33      1       1   PASS
```

每次运行后的校验（`colq/harness.validate`）：

1. **结果行核对**：全部段文件的 `(part,row)` 集合哈希 == 独立单线程全扫的
   ground truth（72000 行，四个场景完全一致）；
2. **实际读量核对**：已提交段恰好无缝铺满每个分区的 `[0, actual_rows)`，
   `committed_rows == 2.4M`；`wasted` 只统计死亡进程已扫未提交的部分；
3. **无重复领取**：每个 `batch_id` 的 claim 事件恰好一次。

收益读法：重切分把长尾从单个 worker 手里分摊到全体（makespan 5.9s→2.6s，
负载比 2.50→1.02），且不引入任何重复读（wasted=0）；杀进程的恢复代价
仅是租约超时（1s）+ 一片未提交数据的重读。
```
data/      # 生成的列式分区 + stats.json + ground_truth.json
runs/      # 每次场景运行的 q.db（协调状态）、results/、metrics.json、worker 日志
colq/      # format / db / query / coordinator / worker / harness
scripts/   # gen_data / run_scenario / demo
tests/     # pytest：格式、领取互斥、切分覆盖、恢复围栏、端到端 kill
```
