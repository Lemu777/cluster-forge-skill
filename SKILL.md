---
name: cluster-forge
description: 通过 SSH 把多台服务器锻造成一台逻辑算力机器：探测每台配置（CPU/内存/GPU/磁盘/网络），按能力向量加权分片各取所长，并行派发并断点续跑，回收合并结果。明确只做粗粒度并行（分片/流水线/MapReduce），并给出为什么细粒度同步在 SSH 上不可行。触发：多台服务器、SSH 批量执行、集群、分布式算力、多机协同、远程跑任务、大规模参数扫描、跨机数据处理。
---

# cluster-forge · 多机锻造

> 一句话：**把 N 台异构机器锻造成一台逻辑计算机**——大 GPU 机干训练、多核机干计算、大内存机干聚合、大磁盘机干暂存；按算力加权切活，SSH 并行派发，断了能续。

## 第一条约束：这不是超算，别当超算用

先把物理账算清楚，否则一切优化都是自欺：

| | 真超算（InfiniBand/共享内存） | SSH 集群（以太网） |
|---|---|---|
| RTT | 1–2 μs | 0.1–1 ms（**慢 100–1000×**） |
| 带宽 | 100–400 Gbps | 1–25 Gbps |
| 同步粒度 | 每次迭代 | **每次任务** |

**并行效率 ≈ T_compute / (T_compute + T_comm + T_sched)**。
单分片计算 10 s → 效率约 80%（可用）；单分片 0.1 s → 效率不到 5%，**比单机串行还慢**。

由此得三条铁律：
1. **只做粗粒度并行**：单一任务 ≥ 3 秒才值得跨机；毫秒级任务一律本机批量跑。
2. **移动计算，不移动数据**：数据在哪台就在哪台算。跨机搬 10 GB 的成本通常高于计算本身。
3. **同步次数压到最低**：每次跨机同步都是真实成本，能在末端一次性合并就绝不中间同步。

## 四步工作流

```
① 画像 probe → ② 能力匹配 → ③ 加权派发 dispatch → ④ 回收合并 collect
```

### ① 画像（probe）

```bash
sh scripts/hosts.sh add node1 10.0.0.11 root 22 ~/.ssh/id_ed25519 compute
sh scripts/hosts.sh ping --hosts hosts.tsv          # 并发探活，先剔除不可达
sh scripts/probe.sh --hosts hosts.tsv --out inventory.tsv
```

产出能力向量：`cores / mem_gb / gpu / vram_mb / disk_free_gb / weight`。画像结果缓存，后续派发直接读，不重复 SSH。

### ② 能力匹配（各取所长的量化实现）

| 任务类型 | 分配依据 | 匹配规则 |
|---|---|---|
| GPU 训练/推理 | vram_mb | 显存放得下才派，放不下拆批或给 CPU 机 |
| CPU 密集计算 | physical cores | 核多的机器多分片 |
| 大内存聚合/join | mem_gb | 只在内存够的机器上跑 reduce |
| 数据暂存/预处理 | disk_free_gb | 大磁盘机做 staging，算完就删 |
| IO 密集 | disk 类型 + 并发 | SSD 机开高并发，HDD 机低并发顺序读 |

`weight` = 归一化能力分，用于**加权分片**：不是每台平均分，而是按算力比例分（32 核机器拿 4 倍于 8 核机器的分片）。这是"各取所长"落到可分片任务的唯一正确做法。

### ③ 加权派发（dispatch）

```bash
# 同一命令派到全部主机（{alias} {host} {weight} {role} {shard} 会被替换）
sh scripts/dispatch.sh --hosts hosts.tsv --cmd 'nproc && uptime'

# 跑脚本 + 断点续跑 + 超时 + 重试
sh scripts/dispatch.sh --hosts hosts.tsv --script job.sh \
  --timeout 7200 --retry 2 --idempotent --jobid scan-v3 --jobs 16

# 按权重切分片，每台吃自己那份
sh scripts/fanout.sh --inventory inventory.tsv --items urls.txt --script fetch.sh
```

关键机制（都在 dispatch.sh 里实现，不是说说而已）：
- **连接复用**：ControlMaster + ControlPersist，省掉每次 1–2 s 的 SSH 握手（多任务时这是最大的隐性浪费）
- **并发上限**：`--jobs`，默认 8；超出会打爆本机 ssh 进程与对端 sshd
- **超时必设**：`timeout` 包裹，防止单机挂死拖垮整批
- **重试退避**：网络抖动是常态，`--retry N` 指数退避重试
- **幂等标记**：`--idempotent` 时远端 `~/.cluster-forge/<jobid>/<alias>.done` 存在即跳过——**这是断点续跑的唯一可靠方式**
- **结果分离**：每台独立 `logs/<alias>.log` + `<alias>.status`，失败单机不污染全局

### ④ 回收合并（collect）

每台产物用 `rsync -az --partial` 增量拉回（断点续传），聚合在编排机做。用 `summary.tsv` 看全貌：

```
alias  status  rc  elapsed  log
node3  ok      0   412.7    logs/node3.log
node5  FAILED  255  -        logs/node5.log
```

## 协同拓扑（五选一，详见 references/topology.md）

| 拓扑 | 适用 | 同步次数 |
|---|---|---|
| 数据分片 fan-out | 可切分的批量任务 | 1（末端） |
| MapReduce | 先并行 map，再集中 reduce | 2 |
| 流水线 pipeline | 工序链，各机负责一段 | 每段 1 次 |
| 主从 master-worker | 任务队列动态分发 | 每任务 1 次 |
| 异构特化 | 按角色固化分工 | 1 |

## 硬护栏（违反即事故）

1. **先 dry-run**：`--dry-run` 打印将执行的完整命令，确认后再真跑
2. **不做系统级变更**：不 `sudo` 装包、不改内核参数、不动防火墙——除非用户显式要求
3. **绝不 `rm -rf` 远端路径**：清理只删本 job 目录内自己创建的文件
4. **密钥不写入任何产物**：配置里只放路径，`ssh-agent` 优先，绝不把私钥内容或密码写进 tsv/日志
5. **生产机默认降级**：`role=prod` 的主机默认只读，写操作需显式 `--allow-write`
6. **数据不越界**：不把 A 机数据默认同步到 B 机（除非任务明确需要），避免敏感数据扩散
7. **超时必设**，禁止无限等待
8. **失败必留证**：日志、退出码、耗时全落盘，不许「静默失败」
9. **可回退**：批量改动前先记录原状态（备份或 git 快照）
10. **小规模试跑**：全量前先用 1–2 个分片验证脚本正确性

## 脚本速查

| 脚本 | 用途 |
|---|---|
| `scripts/hosts.sh` | 清单增删查 + 并发探活（`add/list/remove/ping`） |
| `scripts/probe.sh` | 远程硬件画像 → `inventory.tsv`（含 weight） |
| `scripts/dispatch.sh` | 并行派发：`--cmd`/`--script`、超时、重试、幂等、日志分离 |
| `scripts/fanout.sh` | 按权重切分片 → 派发 → 回收合并 |

```bash
export CLUSTER_FORGE_DIR=/workspace/.wip/<task>/cluster   # 工作目录（清单/日志/产物）
sh scripts/dispatch.sh --runner local --hosts hosts.tsv --cmd 'echo hi'   # 单机联调
```

`--runner local` 把主机名当本地 shell 跑，用于**脚本联调与回归测试**（生产用 `--runner ssh`）。

## 验收标准

- 每台状态可查，无 `unknown` 孤儿
- 失败率 >20% 时**停止加压**，先查网络/密钥/路径，而不是重试到底
- 报告必须给：总墙钟、单机耗时分布、并行效率（= Σ单机耗时 / (墙钟 × 台数)）
- 效率 <50% 要给出原因（通信占比高？分片不均？某台拖后腿？）

## 与其它 skill 挂接

- **hw-maximizer**：单机内部的算力榨干（本 skill 管跨机，它管机内）
- **swarm-orchestrator**：本机 subagent 蜂群；两者可分层——跨机用 cluster-forge，每机内部起蜂群
- **autopilot-skill**：长时批处理的状态落盘与续跑协议
