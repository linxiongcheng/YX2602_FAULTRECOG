#!/usr/bin/env bash
set -eo pipefail

# 自动按 YARN 作业名（默认 yx2602-heartbeat3）定位对应 Application 的昨天和今天监控日志分段，
# 生成近 24 小时性能报告。不连接 Kafka/Ignite，不修改消费位点或运行中的作业。

job_name="yx2602-heartbeat3"
app_id=""
minutes="1440"
output_path=""
simple=0
as_of_latest=0

log_dir="${HEARTBEAT_LOG_DIR:-/home/xiong/projects/YX2602_FAULTRECOG/logs}"
jar_path="${HEARTBEAT_JAR:-/home/xiong/projects/YX2602_FAULTRECOG/target/heartbeat-reader-0.1.0.jar}"
java_bin="${HEARTBEAT_JAVA:-/opt/java11/bin/java}"
xmx="${HEARTBEAT_REPORT_XMX:-1g}"
cdh_env="${HEARTBEAT_CDH_ENV:-/opt/flink-1.20.5/conf/cdh-env.sh}"

usage() {
  cat >&2 <<'EOF'
Usage: bash /home/xiong/projects/YX2602_FAULTRECOG/bin/report-heartbeat-24h.sh [OPTIONS]
  --job-name NAME       YARN 作业名（默认: yx2602-heartbeat3）
  --app-id APP_ID       直接指定 application_xxx_xxx（跳过 YARN 查找）
  --minutes N           统计分钟数，范围 1..1440（默认: 1440）
  --simple              终端直接输出 3 行简洁吞吐摘要
  --as-of-latest        历史模式：以日志中最后一条摘要作为窗口终点
  --output PATH         报告输出路径（默认: logs/heartbeat-performance-24h-<job_name>.md）
  -h, --help            显示帮助
环境变量：HEARTBEAT_REPORT_XMX（默认 1g）
EOF
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --job-name)
      [[ "$#" -ge 2 && -n "$2" && "$2" != -* ]] || { usage; exit 2; }
      job_name="$2"
      shift 2
      ;;
    --app-id)
      [[ "$#" -ge 2 && "$2" =~ ^application_[0-9]+_[0-9]+$ ]] || { usage; exit 2; }
      app_id="$2"
      shift 2
      ;;
    --minutes)
      [[ "$#" -ge 2 && "$2" =~ ^[0-9]+$ ]] || { usage; exit 2; }
      minutes="$2"
      shift 2
      ;;
    --output)
      [[ "$#" -ge 2 && -n "$2" && "$2" != -* ]] || { usage; exit 2; }
      output_path="$2"
      shift 2
      ;;
    --simple)
      simple=1
      shift
      ;;
    --as-of-latest)
      as_of_latest=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      usage
      exit 2
      ;;
  esac
done

if [[ ! -x "$java_bin" ]]; then
  printf 'Missing or non-executable java: %s\n' "$java_bin" >&2
  exit 1
fi
if [[ ! -f "$jar_path" || ! -r "$jar_path" ]]; then
  printf 'Missing or unreadable jar: %s\n' "$jar_path" >&2
  exit 1
fi

find_app_id_by_yarn() {
  local states="$1"
  yarn application -list -appStates "$states" 2>/dev/null \
    | awk -F'\t' -v target="$job_name" '
      {
        id = $1; name = $2
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", id)
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", name)
        if (id ~ /^application_[0-9]+_[0-9]+$/ && name == target) {
          print id
        }
      }
    ' | sort -t_ -k2,2n -k3,3n | tail -n 1
}

if [[ -z "$app_id" ]]; then
  if [[ -r "$cdh_env" ]]; then
    # shellcheck disable=SC1090
    source "$cdh_env"
  fi
  if ! command -v yarn >/dev/null 2>&1; then
    printf 'yarn command not found; pass --app-id application_xxx_xxx explicitly.\n' >&2
    exit 1
  fi
  app_id="$(find_app_id_by_yarn RUNNING || true)"
  if [[ -z "$app_id" ]]; then
    printf 'No RUNNING YARN application named "%s"; checking recent finished/killed applications...\n' "$job_name" >&2
    app_id="$(find_app_id_by_yarn FINISHED,KILLED,FAILED || true)"
  fi
  if [[ -z "$app_id" ]]; then
    printf 'Could not find YARN application for job-name "%s". Pass --app-id explicitly.\n' "$job_name" >&2
    exit 1
  fi
fi

safe_name="${job_name//[^a-zA-Z0-9._-]/_}"
if [[ -z "$output_path" ]]; then
  output_path="$log_dir/heartbeat-performance-24h-${safe_name}.md"
fi

today="$(TZ=Asia/Shanghai date +%F)"
yesterday="$(TZ=Asia/Shanghai date -d 'yesterday' +%F)"
base_log="$log_dir/heartbeat-monitor-${app_id}.log"

shopt -s nullglob
input_files=()
for f in "${base_log}.${yesterday}".* "${base_log}.${today}".* "$base_log"; do
  if [[ -f "$f" ]]; then
    input_files+=("$f")
  fi
done
shopt -u nullglob

if [[ "${#input_files[@]}" -eq 0 ]]; then
  printf 'No monitor log files found for %s (%s) in %s\n' "$job_name" "$app_id" "$log_dir" >&2
  printf 'Expected pattern: %s(.%s.*|.%s.*)?\n' "$base_log" "$yesterday" "$today" >&2
  exit 1
fi

input_args=()
for f in "${input_files[@]}"; do
  input_args+=(--input "$f")
done

extra_args=()
if [[ "$simple" == 1 ]]; then
  extra_args+=(--simple)
fi
if [[ "$as_of_latest" == 1 ]]; then
  extra_args+=(--as-of-latest)
fi

printf 'Job: %s | AppID: %s | Files: %d (%s ~ %s) | Heap: -Xmx%s\n' \
  "$job_name" "$app_id" "${#input_files[@]}" "$yesterday" "$today" "$xmx" >&2

exec "$java_bin" -Xms128m "-Xmx${xmx}" -Dfile.encoding=UTF-8 \
  -cp "$jar_path" \
  com.hitachi.yx2602.heartbeat.monitor.HeartbeatPerformanceReport \
  "${input_args[@]}" \
  --minutes "$minutes" \
  --output "$output_path" \
  "${extra_args[@]}"
