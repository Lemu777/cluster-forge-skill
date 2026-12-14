# cluster-forge 作业计划

## 1. 目标

<一句话说明这批机器要干什么>

## 2. 主机清单（probe 后填）

| alias | host | role | cores | mem_gb | gpu | vram_mb | weight | 分配份额 |
|---|---|---|---|---|---|---|---|---|
| | | | | | | | | |

## 3. 拓扑选择

- [ ] 数据分片 fan-out（末端 1 次同步）
- [ ] MapReduce（map 端先局部聚合）
- [ ] 流水线（段间 rsync）
- [ ] 主从（动态负载均衡）
- [ ] 异构特化

理由：

## 4. 分片粒度核算（3 秒准则）

- 单分片预计计算时长：____ s
- 单分片跨机开销（传输+调度）：____ s
- 预计并行效率 E = ____%
- 效率 <50% 的处置：<减少分片数 / 增大单分片 / 改单机>

## 5. 执行命令

```bash
export CLUSTER_FORGE_DIR=/path/to/work
sh scripts/hosts.sh ping --hosts hosts.tsv
sh scripts/probe.sh --hosts hosts.tsv --out inventory.tsv
sh scripts/fanout.sh --inventory inventory.tsv --items items.txt --script job.sh --dry-run
sh scripts/fanout.sh --inventory inventory.tsv --items items.txt --script job.sh
```

## 6. 护栏确认

- [ ] 已 dry-run 核对命令
- [ ] prod 机未涉及写操作（或已显式 --allow-write）
- [ ] 超时已设（____ s）
- [ ] 幂等已开（--idempotent）
- [ ] 密钥仅路径引用，未写入任何产物
- [ ] 先跑了 1–2 个分片验证

## 7. 结果

| alias | status | rc | elapsed | 产出 |
|---|---|---|---|---|
| | | | | |

- 总墙钟：____ s
- 并行效率：____%
- 失败处置：
