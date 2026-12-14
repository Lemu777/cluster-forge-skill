#!/bin/sh
# fanout.sh — 按算力权重切分片 → 上传 → 一次并行派发
# 核心：不平均分片，按 inventory 的 weight 比例分（32 核机器拿 4 倍于 8 核机器）
# 用法:
#   fanout.sh --inventory inventory.tsv --items urls.txt --script job.sh
#   fanout.sh --inventory inventory.tsv --items urls.txt --script job.sh --runner local --dry-run
set -u
INV="${INVENTORY:-./inventory.tsv}"
ITEMS=""
SCRIPT=""
OUTDIR="${CLUSTER_FORGE_DIR:-./.cluster-forge}/fanout"
HOSTS="${HOSTS:-./hosts.tsv}"
TIMEOUT=7200
RETRY=2
JOBS=8
RUNNER=ssh
DRYRUN=0
NO_UPLOAD=0

while [ $# -gt 0 ]; do case "$1" in
  --inventory) INV="$2"; shift 2;;
  --items) ITEMS="$2"; shift 2;;
  --script) SCRIPT="$2"; shift 2;;
  --outdir) OUTDIR="$2"; shift 2;;
  --hosts) HOSTS="$2"; shift 2;;
  --timeout) TIMEOUT="$2"; shift 2;;
  --retry) RETRY="$2"; shift 2;;
  --jobs) JOBS="$2"; shift 2;;
  --runner) RUNNER="$2"; shift 2;;
  --no-upload) NO_UPLOAD=1; shift;;
  --dry-run) DRYRUN=1; shift;;
  *) echo "✗ 未知参数: $1"; exit 1;;
esac; done

[ -f "$INV" ] || { echo "✗ 找不到 $INV（先跑 probe.sh）"; exit 1; }
[ -f "$ITEMS" ] || { echo "✗ 找不到 --items 清单"; exit 1; }
[ -n "$SCRIPT" ] && { [ -f "$SCRIPT" ] || { echo "✗ 找不到脚本 $SCRIPT"; exit 1; }; }

JOBID="fanout-$(date +%Y%m%d-%H%M%S)"
RDIR="/tmp/cf-$JOBID"
mkdir -p "$OUTDIR/shards" "$OUTDIR/logs" "$OUTDIR/upload"

# ---------- 1. 权重配额 ----------
TOTAL_ITEMS=$(grep -cve '^[[:space:]]*#' -e '^[[:space:]]*$' "$ITEMS")
[ "$TOTAL_ITEMS" -gt 0 ] || { echo "✗ items 为空"; exit 1; }

awk -F'\t' -v T="$TOTAL_ITEMS" '
  NR>1 && $1!~/^#/ && $1!="" { a[++n]=$1; w[n]=($11+0>0)?$11:1; sum+=w[n] }
  END{
    for(i=1;i<=n;i++){ q=w[i]*T/sum; qi=int(q); frac[i]=q-qi; quota[i]=qi; got+=qi }
    left=T-got
    for(j=0;j<left;j++){
      best=-1; bi=0
      for(i=1;i<=n;i++) if(!used[i] && frac[i]>best){best=frac[i]; bi=i}
      if(bi==0) break
      quota[bi]++; used[bi]=1
    }
    for(i=1;i<=n;i++) printf "%s\t%d\t%d\n", a[i], w[i], quota[i]
  }' "$INV" > "$OUTDIR/plan.tsv"

echo "items=$TOTAL_ITEMS  remote_dir=$RDIR"
printf '  %-12s %-8s %s\n' ALIAS WEIGHT QUOTA
awk -F'\t' '{printf "  %-12s %-8s %s\n",$1,$2,$3}' "$OUTDIR/plan.tsv"

# ---------- 2. 切片 ----------
i=0
while IFS='	' read -r a w q; do
  [ -n "$a" ] || continue
  shard="$OUTDIR/shards/$a.txt"; : > "$shard"
  k=0
  while [ "$k" -lt "$q" ]; do
    i=$((i+1)); sed -n "${i}p" "$ITEMS" >> "$shard"; k=$((k+1))
  done
done < "$OUTDIR/plan.tsv"
echo "  shards: $(ls -1 "$OUTDIR/shards" | wc -l | tr -d ' ') 份, 共 $i 条"

if [ "$DRYRUN" = 1 ]; then
  echo "--- dry-run: 将上传并以 $JOBS 并发派发 ---"
  echo "  cmd: sh $RDIR/job.sh $RDIR/items-{alias}.txt"
  exit 0
fi

# ---------- 3. 生成「生效清单」：以 inventory 为准 ----------
# 为什么不在 dispatch 里直接用 hosts.tsv：分片路径按 alias 推导（items-{alias}.txt），
# 若 hosts.tsv 与 inventory 的别名不一致，就会派给不存在的分片。
# 这里统一以 inventory 的 alias/host/user/port/role 为准，key 回查 hosts.tsv。
EFF="$OUTDIR/hosts.effective.tsv"
printf '# alias\thost\tuser\tport\tkey\trole\n' > "$EFF"
awk -F'\t' 'NR>1 && $1!~/^#/ && $1!=""' "$INV" > "$OUTDIR/inv.rows"
while IFS='	' read -r a h u p r c m g v d w; do
  [ -n "${a:-}" ] || continue
  key=$(awk -F'\t' -v x="$a" '$1==x{print $5; exit}' "$HOSTS" 2>/dev/null)
  [ -n "${key:-}" ] || key="-"
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "${h:-}" "${u:-root}" "${p:-22}" "$key" "${r:-compute}" >> "$EFF"
done < "$OUTDIR/inv.rows"

# ---------- 4. 上传 ----------
if [ "$NO_UPLOAD" = 0 ]; then
  while IFS='	' read -r a h u p k r; do
    case "$a" in ''|\#*) continue ;; esac
    [ -n "${h:-}" ] || continue
    [ -s "$OUTDIR/shards/$a.txt" ] || { echo "  skip $a (空分片)"; continue; }
    if [ "$RUNNER" = local ]; then
      mkdir -p "$RDIR"
      cp "$OUTDIR/shards/$a.txt" "$RDIR/items-$a.txt"
      [ -n "$SCRIPT" ] && cp "$SCRIPT" "$RDIR/job.sh"
    else
      kopt=""; [ "$k" != "-" ] && kopt="-i $k"
      # shellcheck disable=SC2086
      ssh $kopt -p "${p:-22}" -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
          -o ControlMaster=auto -o ControlPath="$OUTDIR/.cm-%r@%h:%p" -o ControlPersist=300 \
          "${u:-root}@$h" "mkdir -p $RDIR" 2>/dev/null
      # shellcheck disable=SC2086
      rsync -az -q -e "ssh $kopt -p ${p:-22} -o BatchMode=yes -o StrictHostKeyChecking=accept-new" \
        "$OUTDIR/shards/$a.txt" "${u:-root}@$h:$RDIR/items-$a.txt" || echo "  ⚠ 上传失败: $a"
      if [ -n "$SCRIPT" ]; then
        # shellcheck disable=SC2086
        rsync -az -q -e "ssh $kopt -p ${p:-22} -o BatchMode=yes -o StrictHostKeyChecking=accept-new" \
          "$SCRIPT" "${u:-root}@$h:$RDIR/job.sh" || echo "  ⚠ 脚本上传失败: $a"
      fi
    fi
  done < "$EFF"
  echo "  upload done"
fi

# ---------- 5. 一次并行派发（复用 dispatch.sh，非逐台串行）----------
HERE=$(cd "$(dirname "$0")" && pwd)
if [ -n "$SCRIPT" ]; then
  CMD="sh $RDIR/job.sh $RDIR/items-{alias}.txt"
else
  CMD="echo shard=$RDIR/items-{alias}.txt"
fi

INVENTORY="$INV" sh "$HERE/dispatch.sh" --hosts "$EFF" --cmd "$CMD" \
  --runner "$RUNNER" --timeout "$TIMEOUT" --retry "$RETRY" --jobs "$JOBS" \
  --outdir "$OUTDIR/logs" --jobid "$JOBID" --idempotent
exit $?
