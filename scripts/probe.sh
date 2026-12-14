#!/bin/sh
# probe.sh — 远程硬件画像 → inventory.tsv（含 weight 能力权重）
# 单次 SSH 拉回全部指标，纯 sh 解析（不依赖远端 python）
# 用法: probe.sh [--hosts hosts.tsv] [--runner ssh|local] [--out inventory.tsv] [--jobs N]
set -u
HOSTS="${HOSTS:-./hosts.tsv}"
RUNNER=ssh
OUT="${OUT:-./inventory.tsv}"
JOBS=8
while [ $# -gt 0 ]; do case "$1" in
  --hosts) HOSTS="$2"; shift 2;;
  --runner) RUNNER="$2"; shift 2;;
  --out) OUT="$2"; shift 2;;
  --jobs) JOBS="$2"; shift 2;;
  *) shift;;
esac; done

# 远端探测脚本：纯 POSIX sh，输出 key=value（无 python 依赖）
REMOTE='
L=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 1)
if [ -r /proc/cpuinfo ]; then
  P=$(awk -F: "/^physical id/{gsub(/ /,\"\",\$2);p=\$2} /^core id/{gsub(/ /,\"\",\$2);print p\":\"\$2}" /proc/cpuinfo | sort -u | wc -l | tr -d " ")
else P=$(sysctl -n hw.physicalcpu 2>/dev/null || echo $L); fi
[ "${P:-0}" -gt 0 ] 2>/dev/null || P=$L
if [ -r /proc/meminfo ]; then M=$(awk "/^MemTotal:/{print int(\$2/1048576);exit}" /proc/meminfo)
else M=$(($(sysctl -n hw.memsize 2>/dev/null || echo 0)/1073741824)); fi
VRAM=0; GPU=none
if command -v nvidia-smi >/dev/null 2>&1; then
  G=$(nvidia-smi --query-gpu=name,memory.total --format=csv,noheader,nounits 2>/dev/null | head -1)
  if [ -n "$G" ]; then GPU=$(echo "$G" | cut -d, -f1 | sed "s/^ *//;s/ *$//")
    VRAM=$(nvidia-smi --query-gpu=memory.total --format=csv,noheader,nounits 2>/dev/null | awk "{s+=\$1} END{printf \"%d\", s}"); fi
fi
D=$(df -Pk . 2>/dev/null | awk "NR==2{printf \"%d\", \$4/1048576}")
echo "cores=$P"; echo "logical=$L"; echo "mem_gb=$M"; echo "gpu=$GPU"; echo "vram_mb=$VRAM"; echo "disk_free_gb=${D:-0}"
'

printf '# alias\thost\tuser\tport\trole\tcores\tmem_gb\tgpu\tvram_mb\tdisk_free_gb\tweight\n' > "$OUT"
TMP=$(mktemp -d)
# 注意：不能用 trap EXIT 清理——后台子 shell 会继承该 trap，子进程退出时就把目录删了，
# 导致后续 probe_one 写入失败。改为脚本末尾显式清理。

probe_one() {
  a="$1"; h="$2"; u="$3"; p="$4"; k="$5"; r="$6"
  if [ "$RUNNER" = local ]; then
    res=$(sh -c "$REMOTE" 2>&1)
  else
    kopt=""; [ "$k" != "-" ] && kopt="-i $k"
    # shellcheck disable=SC2086
    res=$(timeout 25 ssh $kopt -p "$p" -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
          -o ConnectTimeout=8 -o ControlMaster=auto -o ControlPath="$TMP/cm-%r@%h:%p" \
          -o ControlPersist=60 "$u@$h" "$REMOTE" 2>&1)
  fi
  printf '%s\n' "$res" > "$TMP/$a.raw"
}

# 并发探测（重定向而非管道：管道会把循环丢进子 shell，wait 等不到孙进程）
n=0
while IFS='	' read -r a h u p k r; do
  case "$a" in ''|\#*) continue ;; esac
  [ -n "${h:-}" ] || continue
  probe_one "$a" "$h" "${u:-root}" "${p:-22}" "${k:--}" "${r:-compute}" &
  n=$((n+1))
  if [ "$n" -ge "$JOBS" ]; then wait; n=0; fi
done < "$HOSTS"
wait

# 组装 + 权重（weight = cores + vram_gb*2；GPU 机器天然吃更多分片）
for f in "$TMP"/*.raw; do
  [ -f "$f" ] || continue
  a=$(basename "$f" .raw)
  cores=$(awk -F= '$1=="cores"{print $2}' "$f"); [ -n "${cores:-}" ] || cores=1
  mem=$(awk -F= '$1=="mem_gb"{print $2}' "$f"); [ -n "${mem:-}" ] || mem=0
  gpu=$(awk -F= '$1=="gpu"{print $2}' "$f"); [ -n "${gpu:-}" ] || gpu=unknown
  vram=$(awk -F= '$1=="vram_mb"{print $2}' "$f"); [ -n "${vram:-}" ] || vram=0
  dfree=$(awk -F= '$1=="disk_free_gb"{print $2}' "$f"); [ -n "${dfree:-}" ] || dfree=0
  case "$cores" in ''|*[!0-9]*) cores=1 ;; esac
  case "$vram" in ''|*[!0-9]*) vram=0 ;; esac
  case "$dfree" in ''|*[!0-9]*) dfree=0 ;; esac
  case "$mem" in ''|*[!0-9]*) mem=0 ;; esac
  w=$(( cores + vram / 512 ))
  [ "$w" -lt 1 ] && w=1
  meta=$(awk -F'\t' -v a="$a" '$1==a{print $2"\t"$3"\t"$4"\t"$6; exit}' "$HOSTS")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "$meta" "$cores" "$mem" "$gpu" "$vram" "$dfree" "$w" >> "$OUT"
done

echo "inventory -> $OUT"
awk -F'\t' 'NR>1{printf "  %-10s cores=%-4s mem=%-5s gpu=%-14s vram=%-6s weight=%s\n",$1,$6,$7,$8,$9,$11}' "$OUT"
rm -rf "$TMP"
