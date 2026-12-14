# cluster-forge 多机锻造

> **把 N 台异构服务器锻造成一台逻辑算力机器**——探测每台配置，按实测能力加权分片，SSH 并行派发，崩了能续跑。大 GPU 机干训练、多核机干计算、大内存机干聚合、大磁盘机干暂存。

## 第一性原理：这不是超算

先把物理账算清，再谈优化：

| | 真超算（InfiniBand） | SSH 集群（以太网） |
|---|---|---|
| RTT | 1–2 μs | 0.1–1 ms（**慢 100–1000×**） |
| 带宽 | 100–400 Gbps | 1–25 Gbps |
| 同步粒度 | 每次迭代 | **每次任务** |

```
并行效率 E = T_compute / (T_compute + T_comm + T_sched + T_imbalance)
```

| 单分片计算 | 跨机开销 | 效率 | 结论 |
|---|---|---|---|
| 10 min | 2 s | ~99% | 理想 |
| 30 s | 2 s | ~94% | 好 |
| 3 s | 2 s | ~60% | 勉强 |
| 0.3 s | 2 s | ~13% | **比串行还慢** |

**3 秒准则**：单分片计算不足 3 秒，别跨机，本机 `xargs -P` 更快。本 skill 强制这条，而不是假装 SSH 能做 MPI。

## 目录

```
cluster-forge/
├── SKILL.md                    # 协议：四步流程、五种拓扑、护栏
├── scripts/hosts.sh            # 清单 CRUD + 并发探活
├── scripts/probe.sh            # 远程硬件画像 → inventory.tsv（含 weight）
├── scripts/dispatch.sh         # 并行派发：超时/重试/幂等/日志分离
├── scripts/fanout.sh           # 加权切片 → 上传 → 一次并行派发
├── references/topology.md      # 拓扑、效率模型、反面案例
├── templates/                  # hosts.tsv、job-plan.md
├── README.md
└── LICENSE                     # MIT
```

## 快速开始

```bash
export CLUSTER_FORGE_DIR=/path/to/work
cp templates/hosts.tsv .

sh scripts/hosts.sh add node1 10.0.0.11 root 22 ~/.ssh/id_ed25519 gpu
sh scripts/hosts.sh add node2 10.0.0.12 root 22 ~/.ssh/id_ed25519 compute
sh scripts/hosts.sh ping --hosts hosts.tsv

sh scripts/probe.sh --hosts hosts.tsv --out inventory.tsv
```

`probe.sh` 给每台机器一个能力向量：

```
  node1      cores=32  mem=128  gpu=A100           vram=40960  weight=112
  node2      cores=8   mem=32   gpu=none           vram=0      weight=8
```

### 加权分片（这就是"各取所长"的量化实现）

```bash
sh scripts/fanout.sh --inventory inventory.tsv --items urls.txt --script job.sh --dry-run
sh scripts/fanout.sh --inventory inventory.tsv --items urls.txt --script job.sh
```

测试套件实测输出（44 条，权重 32/8/4）：

```
  ALIAS        WEIGHT   QUOTA
  big          32       32
  mid          8        8
  small        4        4
```

**不是平均分，是按实测能力比例分**，并用最大余数法保证总和精确。32 核机器拿 4 倍于 8 核机器的工作量。

### 任意派发

```bash
sh scripts/dispatch.sh --hosts hosts.tsv --cmd 'nproc && uptime'
sh scripts/dispatch.sh --hosts hosts.tsv --script job.sh \
  --timeout 7200 --retry 2 --idempotent --jobid scan-v3 --jobs 16 --dry-run
```

实测行为（13 项测试，全部走 `--runner local`，无需真实 sshd）：

| 特性 | 实测结果 |
|---|---|
| 并行 | 4 台各 `sleep 1` → **墙钟 1 秒**（串行 4 秒，**4× 加速**） |
| 幂等 | 同 `--jobid` 重跑 → `skipped=4`，零远端工作 |
| 超时 | `sleep 5` + `--timeout 1` → `timeout=1` |
| 重试 | 强制失败 + `--retry 2` → **共 3 次尝试**（1+2） |
| prod 护栏 | 向 `role=prod` 写 → `refused` |
| dry-run | 打印完整远端命令，零执行 |

## 关键实现

- **连接复用**：`ControlMaster`/`ControlPersist`。每次新 SSH 握手 1–2 秒，10 个任务 × 20 台会白扔 200–400 秒。
- **零 RTT 幂等**：远端标记检查与落地都嵌在同一次 SSH 调用里，不额外往返；重跑崩溃批次近乎零成本。
- **每台隔离**：一机一日志一状态文件，单点故障不污染整批。
- **效率度量**：每次运行报 `parallel_efficiency = Σ单机耗时 / (墙钟 × 台数)`；<50% 或墙钟 <100 ms（任务太短）都会告警。
- **先聚合再回传**：map 端局部聚合是降传输量最大的杠杆（常降 10–100×）。

## 五种拓扑

| 拓扑 | 适用 | 同步次数 |
|---|---|---|
| 数据分片 fan-out | 可切分批量任务 | 1（末端） |
| MapReduce | 先并行 map，再全局 reduce | 2 |
| 流水线 | 分阶段 ETL/训练 | 每段 1 次 |
| 主从 | 任务耗时极不均匀 | 每任务 1 次 |
| 异构特化 | 按节点类型固化分工 | 1 |

## 别用它做这些

分布式 DDP 训练（每步 all-reduce）、上千条微小命令（握手成本吃掉一切）、共享内存计算、毫秒级 RPC。这些需要真 HPC 互联或单机。

## 护栏

先 `--dry-run` · 不 `sudo`/不改系统 · 绝不 `rm -rf` 远端路径 · 密钥只写路径绝不进产物 · `role=prod` 默认只读（需 `--allow-write`）· 超时必设 · 失败必留证 · 全量前先小批试跑。

## 配套

- [hw-maximizer-skill](https://github.com/Lemu777/hw-maximizer-skill)——管**机内**榨干，本 skill 管**跨机**分发
- [swarm-orchestrator-skill](https://github.com/Lemu777/swarm-orchestrator-skill)——每机内部起 subagent 蜂群
- [autopilot-skill](https://github.com/Lemu777/autopilot-skill)——长批次保活与断点续跑

## 许可

MIT
