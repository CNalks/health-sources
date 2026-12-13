#!/usr/bin/env bash
# 经受限密钥调用服务器上的 hs-intake 目标，SSH 连接层失败（exit 255）时重试。
#   intake-ssh.sh <target> [--in FILE] [--out FILE]
# 需要环境变量 HOST、PORT 和 ~/.ssh/intake、~/.ssh/known_hosts（由工作流的 SSH setup 步骤写入）。
# 只有 255 重试：其他非零退出码是接收脚本拒收 / 安装脚本失败，重试没有意义，原样返回。
# --out 每次尝试都重写目标文件，失败的半截输出不会和下一次拼在一起。
set -uo pipefail
target=${1:?target}; shift
in=/dev/null; out=/dev/stdout
while [ $# -gt 0 ]; do
  case "$1" in
    --in) in=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
attempts=${INTAKE_ATTEMPTS:-4}
for ((i = 1; i <= attempts; i++)); do
  ssh -q -i ~/.ssh/intake -p "$PORT" -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=30 \
      -o ServerAliveInterval=15 -o ServerAliveCountMax=4 "hs-intake@$HOST" "$target" < "$in" > "$out"
  rc=$?
  if [ "$rc" -ne 255 ]; then exit "$rc"; fi
  echo "::warning::ssh to intake ($target) failed, attempt $i/$attempts" >&2
  if [ "$i" -lt "$attempts" ]; then sleep $((i * 30)); fi
done
exit 255
