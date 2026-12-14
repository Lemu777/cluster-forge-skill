#!/bin/sh
# hosts.sh — 主机清单管理与并发探活
# 清单格式 (TSV, 允许 # 注释与空行):
#   alias  host  user  port  key  role
# role ∈ compute | gpu | mem | storage | prod
set -u
CFD="${CLUSTER_FORGE_DIR:-./.cluster-forge}"
HOSTS="${HOSTS:-./hosts.tsv}"
cmd="${1:-}"; [ $# -gt 0 ] && shift

ensure() { [ -f "$HOSTS" ] || printf '# alias\thost\tuser\tport\tkey\trole\n' > "$HOSTS"; }

rows() { awk -F'\t' '!/^#/ && NF>=3 && $1!=""{print}' "$HOSTS" 2>/dev/null; }

case "$cmd" in
  init)
    ensure; mkdir -p "$CFD"
    echo "hosts at $HOSTS ; workdir at $CFD" ;;

  add) # add <alias> <host> [user] [port] [key] [role]
    ensure
    a="${1:-}"; h="${2:-}"; u="${3:-root}"; p="${4:-22}"; k="${5:--}"; r="${6:-compute}"
    [ -n "$a" ] && [ -n "$h" ] || { echo "✗ 用法: add <alias> <host> [user] [port] [key] [role]"; exit 1; }
    if rows | awk -F'\t' -v a="$a" '$1==a{found=1} END{exit found?0:1}'; then
      echo "✗ 别名已存在: $a"; exit 2
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$a" "$h" "$u" "$p" "$k" "$r" >> "$HOSTS"
    echo "added $a -> $u@$h:$p ($r)" ;;

  remove) # remove <alias>
    a="${1:-}"; [ -n "$a" ] || { echo "✗ 用法: remove <alias>"; exit 1; }
    grep -v "^$a	" "$HOSTS" > "$HOSTS.t" 2>/dev/null; mv "$HOSTS.t" "$HOSTS"
    echo "removed $a (若不存在则无变化)" ;;

  list)
    printf '%-10s %-18s %-8s %-6s %-10s\n' ALIAS HOST USER PORT ROLE
    rows | awk -F'\t' '{printf "%-10s %-18s %-8s %-6s %-10s\n", $1,$2,$3,$4,$6}' ;;

  ping) # 并发探活
    RUNNER=ssh; JOBS="${JOBS:-16}"
    while [ $# -gt 0 ]; do case "$1" in
      --runner) RUNNER="$2"; shift 2;;
      --jobs) JOBS="$2"; shift 2;;
      --hosts) HOSTS="$2"; shift 2;;
      *) shift;;
    esac; done
    rows | while IFS='	' read -r a h u p k r; do
      [ -n "${a:-}" ] || continue
      t0=$(date +%s)
      if [ "$RUNNER" = local ]; then
        out=$(sh -c 'echo alive' 2>&1)
      else
        kopt=""; [ "$k" != "-" ] && kopt="-i $k"
        # shellcheck disable=SC2086
        out=$(timeout 10 ssh $kopt -p "$p" -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
              -o ConnectTimeout=6 "$u@$h" 'echo alive' 2>&1)
      fi
      dt=$(( $(date +%s) - t0 ))
      case "$out" in *alive*) echo "OK	$a	${dt}s" ;; *) echo "DEAD	$a	${dt}s	$(printf '%s' "$out" | head -1)" ;; esac
    done ;;
  *)
    echo "用法: hosts.sh init|add <alias> <host> [user] [port] [key] [role]|remove <alias>|list|ping [--runner ssh|local] [--jobs N]"
    [ -n "$cmd" ] && exit 1 ;;
esac
