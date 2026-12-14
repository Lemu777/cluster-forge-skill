# cluster-forge

> **Forge N heterogeneous servers into one logical compute machine** — profile each node, split work by measured capability, dispatch over SSH in parallel, resume after crashes. Big-GPU boxes train, many-core boxes compute, big-RAM boxes reduce, big-disk boxes stage.

## First principle: this is not a supercomputer

Get the physics right before tuning anything:

| | Real HPC (InfiniBand) | SSH cluster (Ethernet) |
|---|---|---|
| RTT | 1–2 μs | 0.1–1 ms (**100–1000× slower**) |
| Bandwidth | 100–400 Gbps | 1–25 Gbps |
| Sync granularity | every iteration | **every task only** |

```
efficiency E = T_compute / (T_compute + T_comm + T_sched + T_imbalance)
```

| Per-shard compute | Cross-machine overhead | Efficiency | Verdict |
|---|---|---|---|
| 10 min | 2 s | ~99% | ideal |
| 30 s | 2 s | ~94% | good |
| 3 s | 2 s | ~60% | marginal |
| 0.3 s | 2 s | ~13% | **slower than serial** |

**The 3-second rule**: only shard across machines when one shard takes ≥3 s. Otherwise run locally with `xargs -P`. This skill enforces the rule instead of pretending SSH can do MPI.

## What's inside

```
cluster-forge/
├── SKILL.md                    # protocol: 4 steps, 5 topologies, guardrails
├── scripts/hosts.sh            # inventory CRUD + concurrent reachability ping
├── scripts/probe.sh            # remote hardware profile → inventory.tsv (+weight)
├── scripts/dispatch.sh         # parallel dispatch: timeout / retry / idempotent / logs
├── scripts/fanout.sh           # weighted sharding → upload → single parallel dispatch
├── references/topology.md      # topologies, efficiency math, anti-patterns
├── templates/                  # hosts.tsv, job-plan.md
├── README.zh-CN.md
└── LICENSE                     # MIT
```

## Quick start

```bash
export CLUSTER_FORGE_DIR=/path/to/work
cp templates/hosts.tsv .

sh scripts/hosts.sh add node1 10.0.0.11 root 22 ~/.ssh/id_ed25519 gpu
sh scripts/hosts.sh add node2 10.0.0.12 root 22 ~/.ssh/id_ed25519 compute
sh scripts/hosts.sh ping --hosts hosts.tsv

sh scripts/probe.sh --hosts hosts.tsv --out inventory.tsv
```

`probe.sh` returns a capability vector per node:

```
  node1      cores=32  mem=128  gpu=A100           vram=40960  weight=112
  node2      cores=8   mem=32   gpu=none           vram=0      weight=8
```

### Weighted sharding (this is what "use each for its strength" means)

```bash
sh scripts/fanout.sh --inventory inventory.tsv --items urls.txt --script job.sh --dry-run
sh scripts/fanout.sh --inventory inventory.tsv --items urls.txt --script job.sh
```

Measured output from the test suite (44 items, weights 32/8/4):

```
  ALIAS        WEIGHT   QUOTA
  big          32       32
  mid          8        8
  small        4        4
```

Not equal shares — **shares proportional to measured capability**, with largest-remainder rounding so the total is exact. A 32-core box does 4× the work of an 8-core box.

### Dispatch anything

```bash
sh scripts/dispatch.sh --hosts hosts.tsv --cmd 'nproc && uptime'
sh scripts/dispatch.sh --hosts hosts.tsv --script job.sh \
  --timeout 7200 --retry 2 --idempotent --jobid scan-v3 --jobs 16 --dry-run
```

Verified behaviour (13-test suite, all `--runner local` so no sshd needed):

| Property | Test result |
|---|---|
| Parallelism | 4 hosts × `sleep 1` → **1 s wall** (serial = 4 s, **4× speedup**) |
| Idempotency | re-run with same `--jobid` → `skipped=4`, zero remote work |
| Timeout | `sleep 5` with `--timeout 1` → `timeout=1` |
| Retry | forced failure with `--retry 2` → **3 attempts** (1+2) |
| Prod guard | write to `role=prod` → `refused` |
| Dry-run | prints full remote command, executes nothing |

## How the hard parts work

- **Connection reuse** — `ControlMaster`/`ControlPersist`; a fresh SSH handshake costs 1–2 s, so 10 jobs × 20 hosts would burn 200–400 s in handshakes alone.
- **Zero-RTT idempotency** — the remote marker check and write live *inside* the same SSH call; no extra round trip, and re-running a crashed batch is free.
- **Per-host isolation** — one log + one status file per host; one dead node never poisons the batch.
- **Efficiency measurement** — every run reports `parallel_efficiency = Σ per-host time / (wall × hosts)` and warns when it's <50% or when wall <100 ms (task too short to shard).
- **Smart reduce** — map-side partial aggregation before shipping results back is the single biggest transfer saver (often 10–100×).

## The 5 topologies

| Topology | Use when | Syncs |
|---|---|---|
| Data-shard fan-out | splittable batch work | 1 (end) |
| MapReduce | parallel map, global reduce | 2 |
| Pipeline | staged ETL / training | 1 per stage |
| Master-worker | wildly uneven task durations | 1 per task |
| Heterogeneous specialization | fixed roles per node type | 1 |

## Don't use it for

Distributed DDP training (per-iteration all-reduce), thousands of tiny commands (handshake dominates), shared-memory workloads, millisecond RPC. Those need real HPC interconnects or a single machine.

## Guardrails

`--dry-run` first · no `sudo`/system changes · never `rm -rf` remote paths · keys by path only, never in artifacts · `role=prod` is read-only unless `--allow-write` · timeout always set · failures always logged · small-batch trial before full run.

## Pairs well with

- [hw-maximizer-skill](https://github.com/Lemu777/hw-maximizer-skill) — squeeze each node *internally*; this skill spreads work *across* nodes
- [swarm-orchestrator-skill](https://github.com/Lemu777/swarm-orchestrator-skill) — subagent swarm *inside* each node, cluster forge *between* nodes
- [autopilot-skill](https://github.com/Lemu777/autopilot-skill) — keepalive + crash-resume for long batches

## License

MIT
