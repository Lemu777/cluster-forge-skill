#!/bin/sh
# dispatch.sh — 并行派发命令/脚本到多台主机
# 特性：并发上限 / 超时 / 指数退避重试 / 幂等标记(零额外 RTT) / 每台独立日志 / dry-run
# 占位符：{alias} {host} {user} {port} {role} {weight} {shard}
# 用法：
#   dispatch.sh --hosts hosts.tsv --cmd 'nproc && uptime'
#   dispatch.sh --hosts hosts.tsv --script job.sh --timeout 7200 --retry 2 --idempotent --jobid scan-v3
#   dispatch.sh --hosts hosts.tsv --cmd 'echo hi' --runner local     # 单机联调/回归
set -u
HOSTS="${HOSTS:-./hosts.tsv}"
RUNNER=ssh
JOBS=8
TIMEOUT=3600
RETRY=1
OUTDIR="${CLUSTER_FORGE_DIR:-./.cluster-forge}/run"
JOBID=""
IDEMP=0
DRYRUN=0
CMD=""
SCRIPT=""
SHARD=""
ALLOW_WRITE=0

while [ $# -gt 0 ]; do case "$1" in
  --hosts) HOSTS="$2"; shift 2;;
  --cmd) CMD="$2"; shift 2;;
  --script) SCRIPT="$2"; shift 2;;
  --shard) SHARD="$2"; shift 2;;
  --runner) RUNNER="$2"; shift 2;;
  --jobs) JOBS="$2"; shift 2;;
  --timeout) TIMEOUT="$2"; shift 2;;
  --retry) RETRY="$2"; shift 2;;
  --outdir) OUTDIR="$2"; shift 2;;
  --jobid) JOBID="$2"; shift 2;;
  --idempotent) IDEMP=1; shift;;
  --dry-run) DRYRUN=1; shift;;
  --allow-write) ALLOW_WRITE=1; shift;;
  -h|--help) sed -n '2,12p' "$0"; exit 0;;
  *) echo "✗ 未知参数: $1"; exit 1;;
esac; done

[ -n "$CMD" ] || [ -n "$SCRIPT" ] || { echo "✗ 需要 --cmd 或 --script"; exit 1; }
[ -f "$HOSTS" ] || { echo "✗ 找不到清单 $HOSTS"; exit 1; }
[ -n "$JOBID" ] || JOBID="job-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUTDIR"

BODY="$CMD"
[ -n "$SCRIPT" ] && { [ -f "$SCRIPT" ] || { echo "✗ 找不到脚本 $SCRIPT"; exit 1; }; BODY=$(cat "$SCRIPT"); }

expand() { # $1=body $2=alias $3=host $4=user $5=port $6=role $7=weight $8=shard
  printf '%s' "$1" | sed -e "s|{alias}|$2|g" -e "s|{host}|$3|g" -e "s|{user}|$4|g" \
    -e "s|{port}|$5|g" -e "s|{role}|$6|g" -e "s|{weight}|$7|g" -e "s|{shard}|$8|g"
}

# 毫秒时钟（GNU date 支持 %3N；其他平台退回秒级×1000，保证单位一致）
now_ms() {
  t=$(date +%s%3N 2>/dev/null)
  case "$t" in ''|*[!0-9]*) echo $(( $(date +%s) * 1000 )) ;; *) echo "$t" ;; esac
}

# 幂等标记：远端检查/落地都在同一次 SSH 内完成，零额外 RTT
wrap_idem() {
  [ "$IDEMP" = 1 ] || { printf '%s\n' "$1"; return; }
  printf '%s\n' 'CF_MARK="$HOME/.cluster-forge/'"$JOBID"'/'"${2}"'.done"'
  printf '%s\n' 'if [ -f "$CF_MARK" ]; then echo "__CF_SKIP__"; exit 0; fi'
  printf '%s\n' "$1"
  printf '%s\n' 'rc=$?'
  printf '%s\n' '[ $rc -eq 0 ] && { mkdir -p "$(dirname "$CF_MARK")"; : > "$CF_MARK"; }'
  printf '%s\n' 'exit $rc'
}

run_one() {
  a="$1"; h="$2"; u="$3"; p="$4"; k="$5"; r="$6"; w="$7"; sh="$8"
  log="$OUTDIR/$a.log"; st="$OUTDIR/$a.status"
  body=$(expand "$BODY" "$a" "$h" "$u" "$p" "$r" "$w" "$sh")
  remote=$(wrap_idem "$body" "$a")

  if [ "$DRYRUN" = 1 ]; then
    printf '[dry-run] %s (%s@%s:%s role=%s weight=%s)\n%s\n---\n' "$a" "$u" "$h" "$p" "$r" "$w" "$remote"
    printf 'skipped\t0\t0\n' > "$st"
    return 0
  fi

  attempt=0; t0=$(now_ms)
  while : ; do
    attempt=$((attempt+1))
    if [ "$RUNNER" = local ]; then
      timeout "$TIMEOUT" sh -c "$remote" > "$log" 2>&1
      rc=$?
    else
      kopt=""; [ "$k" != "-" ] && kopt="-i $k"
      # ControlMaster 复用：多任务场景省掉每次 1-2s 握手
      # shellcheck disable=SC2086
      timeout "$((TIMEOUT + 15))" ssh $kopt -p "$p" -o BatchMode=yes \
        -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 \
        -o ServerAliveInterval=30 -o ServerAliveCountMax=3 \
        -o ControlMaster=auto -o ControlPath="$OUTDIR/.cm-%r@%h:%p" -o ControlPersist=300 \
        "$u@$h" "$remote" > "$log" 2>&1
      rc=$?
    fi
    el=$(( $(now_ms) - t0 ))

    if [ "$rc" = 0 ]; then
      if grep -q '__CF_SKIP__' "$log" 2>/dev/null; then
        printf 'skipped\t0\t%s\n' "$el" > "$st"
      else
        printf 'ok\t0\t%s\n' "$el" > "$st"
      fi
      return 0
    fi
    if [ "$rc" = 124 ] || [ "$rc" = 137 ]; then
      printf 'timeout\t%s\t%s\n' "$rc" "$el" > "$st"
      tail -5 "$log" >> "$log" 2>/dev/null || true
      return 0
    fi
    if [ "$attempt" -gt "$RETRY" ]; then
      printf 'FAILED\t%s\t%s\n' "$rc" "$el" > "$st"
      return 0
    fi
    sleep $(( attempt * 2 ))   # 指数退避（线性起步，避免风暴）
  done
}

# ---------- 主循环（重定向而非管道，保住计数器）----------
# 并发控制用「分批 wait」：POSIX sh 没有 wait -n / jobs -r，分批是最可靠的可移植写法。
# --jobs 即批大小；跨批会有最长任务拖尾，因此分片粒度应尽量均匀（见 references/topology.md）。
WALL0=$(now_ms)
n=0
while IFS='	' read -r a h u p k r; do
  case "$a" in ''|\#*) continue ;; esac
  [ -n "${h:-}" ] || continue
  case "$r" in ''|-) r=compute ;; esac
  w=$(awk -F'\t' -v a="$a" '$1==a{print $11; exit}' "${INVENTORY:-/dev/null}" 2>/dev/null)
  [ -n "${w:-}" ] || w=1
  # prod 只读护栏
  if [ "$r" = prod ] && [ "$ALLOW_WRITE" = 0 ] && [ "$DRYRUN" = 0 ]; then
    case "$BODY" in
      *">"*|*"rm "*|*"dd "*|*mkfs*|*systemctl*|*chmod*|*"mv "*)
        printf 'refused\t0\t0\n' > "$OUTDIR/$a.status"; echo "⚠ $a: prod 只读，拒绝写操作（需 --allow-write）" >&2; continue ;;
    esac
  fi
  run_one "$a" "$h" "${u:-root}" "${p:-22}" "${k:--}" "$r" "$w" "${SHARD:-}" &
  n=$((n+1))
  if [ "$n" -ge "$JOBS" ]; then wait; n=0; fi
done < "$HOSTS"
wait
WALL=$(( $(now_ms) - WALL0 ))
[ "$WALL" -gt 0 ] || WALL=1

# ---------- 汇总 ----------
SUM="$OUTDIR/summary.tsv"
printf 'alias\tstatus\trc\telapsed_s\tlog\n' > "$SUM"
sum_el=0; ok=0; bad=0; skip=0; to=0
for f in "$OUTDIR"/*.status; do
  [ -f "$f" ] || continue
  a=$(basename "$f" .status)
  IFS='	' read -r s rc el < "$f"
  el=${el:-0}
  els=$(awk -v m="$el" 'BEGIN{printf "%.1f", m/1000}')
  printf '%s\t%s\t%s\t%s\t%s\n' "$a" "$s" "$rc" "$els" "$OUTDIR/$a.log" >> "$SUM"
  sum_el=$((sum_el + el))
  case "$s" in ok) ok=$((ok+1));; skipped) skip=$((skip+1));; timeout) to=$((to+1)); bad=$((bad+1));; *) bad=$((bad+1));; esac
done

total=$((ok + bad + skip))
printf '\n%-10s %-8s %-4s %-9s %s\n' ALIAS STATUS RC ELAPSED_S LOG
awk -F'\t' 'NR>1{printf "%-10s %-8s %-4s %-9s %s\n",$1,$2,$3,$4,$5}' "$SUM"

echo
printf 'hosts=%s ok=%s failed=%s skipped=%s timeout=%s wall=%.1fs\n' \
  "$total" "$ok" "$bad" "$skip" "$to" "$(awk -v m="$WALL" 'BEGIN{printf "%.1f", m/1000}')"
if [ "$total" -gt 0 ] && [ "$WALL" -gt 0 ]; then
  eff=$(awk -v s="$sum_el" -v w="$WALL" -v n="$total" 'BEGIN{if(w*n>0)printf "%.0f", 100*s/(w*n); else print 0}')
  echo "parallel_efficiency=${eff}%  (= Σ单机耗时 / (墙钟 × 台数))"
  if [ "$WALL" -lt 100 ]; then
    echo "⚠ 墙钟 <100ms：本批任务过短，跨机并行开销远大于收益（见 SKILL 的 3 秒准则）"
  elif [ "$eff" -lt 50 ]; then
    echo "⚠ 效率<50%：检查分片是否不均 / 某台拖后腿 / 通信占比过高"
  fi
fi
echo "summary -> $SUM"

if [ "$bad" -gt 0 ]; then exit 1; fi
exit 0
