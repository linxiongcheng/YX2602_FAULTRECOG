#!/usr/bin/env bash
set -eo pipefail

project_dir=/home/xiong/projects/YX2602_FAULTRECOG
flink_home=/opt/flink-1.20.5
java_home=/opt/java11
jar_file="$project_dir/target/heartbeat-reader-0.1.0.jar"
log_dir="$project_dir/logs"
time_log="$log_dir/heartbeat-test-time.log"
time_pid_file="$log_dir/heartbeat-test-time.pid"
test_classpath="$jar_file:$flink_home/lib/*"
java_opens=(
  --add-opens=java.base/java.nio=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
  --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.util=ALL-UNNAMED
  --add-opens=java.base/java.io=ALL-UNNAMED
)

usage() {
  printf '%s\n' \
    'Usage: bash bin/heartbeat-test.sh run-all [--topics LIST] [--output /absolute/path/data-raw.txt]' \
    '       bash bin/heartbeat-test.sh sample-and-import [--topics LIST] [--output /absolute/path/data-raw.txt]' \
    '       bash bin/heartbeat-test.sh sample [--topics LIST] [--config FILE] [--output FILE]' \
    '       bash bin/heartbeat-test.sh import [/absolute/path/data.txt]' \
    '       bash bin/heartbeat-test.sh advance-time [--config FILE]' \
    '       bash bin/heartbeat-test.sh stop-advance-time' \
    '       bash bin/heartbeat-test.sh release-lock --confirm-stopped [--config FILE]'
}

validate_data_path() {
  local data_file="$1"
  local data_name="${data_file##*/}"
  if [[ "$data_file" != /* || ! "$data_name" =~ ^[A-Za-z0-9._-]+$ || "$data_name" == local.properties ]]; then
    printf '%s\n' 'Data must be an absolute path with a simple filename distinct from local.properties.' >&2
    exit 2
  fi
}

stop_advance_time() {
  local pids=()
  local pid
  if [[ -r "$time_pid_file" ]]; then
    read -r pid < "$time_pid_file" || true
    if [[ "${pid:-}" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
      local args
      args=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
      if [[ "$args" == *HeartbeatTestTool* && "$args" == *advance-time* ]]; then
        pids+=("$pid")
      fi
    fi
  fi
  while IFS= read -r pid; do
    [[ "$pid" =~ ^[0-9]+$ ]] || continue
    local seen=0 existing
    for existing in "${pids[@]}"; do
      if [[ "$existing" == "$pid" ]]; then
        seen=1
        break
      fi
    done
    if [[ "$seen" == 0 ]]; then
      pids+=("$pid")
    fi
  done < <(ps -eo pid=,args= | awk '/HeartbeatTestTool/ && /advance-time/ && !/awk/ {print $1}')

  if [[ "${#pids[@]}" -eq 0 ]]; then
    rm -f -- "$time_pid_file"
    return 0
  fi

  printf '检测到旧的 advance-time 进程 (PID: %s)，正在停止...\n' "${pids[*]}"
  kill "${pids[@]}" 2>/dev/null || true
  local waited=0
  while [[ "$waited" -lt 15 ]]; do
    local alive=0
    for pid in "${pids[@]}"; do
      if kill -0 "$pid" 2>/dev/null; then
        alive=1
        break
      fi
    done
    if [[ "$alive" == 0 ]]; then
      break
    fi
    sleep 1
    waited=$((waited + 1))
  done
  for pid in "${pids[@]}"; do
    if kill -0 "$pid" 2>/dev/null; then
      printf '旧 advance-time 进程未能正常退出 (PID=%s)，请手动检查。\n' "$pid" >&2
      exit 1
    fi
  done
  rm -f -- "$time_pid_file"
}

prepare_import() {
  local data_file="$1"
  local index_file="$data_file.index"
  local config_file="$project_dir/config/local.properties"
  validate_data_path "$data_file"
  for required_file in "$data_file" "$index_file" "$config_file" "$jar_file"; do
    if [[ ! -r "$required_file" ]]; then
      printf 'Missing or unreadable: %s\n' "$required_file" >&2
      exit 1
    fi
  done
  source "$flink_home/conf/cdh-env.sh"
  export JAVA_HOME="$java_home"
  export PATH="$java_home/bin:$PATH"

  "$java_home/bin/java" -Xmx256m -Dfile.encoding=UTF-8 "${java_opens[@]}" \
    -cp "$test_classpath" com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatTestTool recover-lock --config "$config_file"
}

submit_import_job() {
  local data_file="$1"
  local index_file="$data_file.index"
  local config_file="$project_dir/config/local.properties"
  local data_name="${data_file##*/}"
  local flink_java_opts="-Denv.java.opts.all=${java_opens[*]}"

  "$flink_home/bin/flink" run-application \
    -t yarn-application \
    "-Denv.java.home=$java_home" \
    "-Dcontainerized.master.env.JAVA_HOME=$java_home" \
    "-Dcontainerized.taskmanager.env.JAVA_HOME=$java_home" \
    "$flink_java_opts" \
    -Dyarn.application.name=yx2602-heartbeat-file-test \
    -Djobmanager.memory.process.size=1024m \
    -Dtaskmanager.memory.process.size=2048m \
    -Dtaskmanager.numberOfTaskSlots=2 \
    -Dclassloader.parent-first-patterns.additional=org.apache.kafka. \
    "-Dyarn.ship-files=$config_file;$data_file;$index_file" \
    -c com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatFileTestJob \
    "$jar_file" --config local.properties --data "$data_name"
}

wait_for_yarn_app() {
  local app_id="$1"
  local last_state=""
  printf '等待 Flink 导入作业完成: %s\n' "$app_id"
  while true; do
    local status state final_state
    status=$(yarn application -status "$app_id" 2>/dev/null || true)
    state=$(printf '%s\n' "$status" | sed -nE 's/^[[:space:]]*State[[:space:]]*:[[:space:]]*([A-Z]+).*/\1/p' | head -n 1)
    final_state=$(printf '%s\n' "$status" | sed -nE 's/^[[:space:]]*Final-State[[:space:]]*:[[:space:]]*([A-Z]+).*/\1/p' | head -n 1)
    if [[ -n "$state" && "$state" != "$last_state" ]]; then
      printf '%s %s State=%s Final-State=%s\n' "$(TZ=Asia/Shanghai date '+%F %T')" "$app_id" "$state" "${final_state:-UNDEFINED}"
      last_state="$state"
    fi
    case "$state" in
      FINISHED)
        if [[ "$final_state" == "SUCCEEDED" ]]; then
          return 0
        fi
        printf '导入作业结束但未成功: %s (Final-State=%s)\n' "$app_id" "${final_state:-UNKNOWN}" >&2
        return 1
        ;;
      FAILED|KILLED)
        printf '导入作业失败或被终止: %s (State=%s, Final-State=%s)\n' "$app_id" "$state" "${final_state:-UNKNOWN}" >&2
        return 1
        ;;
    esac
    sleep 5
  done
}

start_advance_time_bg() {
  local config_file="$project_dir/config/local.properties"
  mkdir -p "$log_dir"
  nohup "$java_home/bin/java" -Xms32m -Xmx256m -Dfile.encoding=UTF-8 \
    "${java_opens[@]}" \
    -cp "$test_classpath" com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatTestTool advance-time --config "$config_file" \
    > "$time_log" 2>&1 < /dev/null &
  local pid=$!
  printf '%s\n' "$pid" > "$time_pid_file"
  sleep 2
  if ! kill -0 "$pid" 2>/dev/null; then
    printf 'advance-time 启动后异常退出，最近日志 (%s):\n' "$time_log" >&2
    tail -n 30 "$time_log" >&2 || true
    rm -f -- "$time_pid_file"
    exit 1
  fi
  printf 'advance-time 已在后台启动: PID=%s\n' "$pid"
  printf '日志查看: tail -F %s\n' "$time_log"
  printf '停止命令: bash %s/bin/heartbeat-test.sh stop-advance-time\n' "$project_dir"
}

run_sample_to_target() {
  local data_file="$1"
  shift
  local config_file="$project_dir/config/local.properties"
  validate_data_path "$data_file"
  for required_file in "$config_file" "$jar_file"; do
    if [[ ! -r "$required_file" ]]; then
      printf 'Missing or unreadable: %s\n' "$required_file" >&2
      exit 1
    fi
  done
  local data_dir="${data_file%/*}"
  [[ -n "$data_dir" ]] || data_dir="/"
  local data_name="${data_file##*/}"
  mkdir -p "$data_dir"
  staging_file="${data_dir%/}/.${data_name}.staging-$$"
  cleanup_staging() {
    rm -f -- "$staging_file" "$staging_file.index"
  }
  trap cleanup_staging EXIT

  "$java_home/bin/java" -Xms32m -Xmx512m -Dfile.encoding=UTF-8 \
    -cp "$test_classpath" com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatTestTool sample \
    --config "$config_file" "$@" --output "$staging_file"

  mv -f -- "$staging_file.index" "$data_file.index"
  mv -f -- "$staging_file" "$data_file"
  trap - EXIT
}

parse_combined_args() {
  combined_data_file="$project_dir/data-raw.txt"
  combined_topic_args=()
  local output_set=0
  while [[ "$#" -gt 0 ]]; do
    case "$1" in
      --topics)
        if [[ "$#" -lt 2 || "${#combined_topic_args[@]}" != 0 || -z "${2//[[:space:]]/}" || "$2" == -* ]]; then
          usage >&2
          exit 2
        fi
        combined_topic_args=(--topics "$2")
        shift 2
        ;;
      --output)
        if [[ "$#" -lt 2 || "$output_set" != 0 || -z "$2" || "$2" == -* ]]; then
          usage >&2
          exit 2
        fi
        combined_data_file="$2"
        output_set=1
        shift 2
        ;;
      *)
        usage >&2
        exit 2
        ;;
    esac
  done
}

command="${1:-}"
if [[ "$#" -gt 0 ]]; then
  shift
fi

case "$command" in
  sample)
    exec "$java_home/bin/java" -Xms32m -Xmx512m -Dfile.encoding=UTF-8 \
      -cp "$test_classpath" com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatTestTool sample "$@"
    ;;
  import)
    if [[ "$#" -gt 1 ]]; then
      printf '%s\n' 'Usage: bash bin/heartbeat-test.sh import [/absolute/path/data.txt]' >&2
      exit 2
    fi
    target_data="${1:-$project_dir/data.txt}"
    prepare_import "$target_data"
    submit_import_job "$target_data"
    ;;
  sample-and-import)
    parse_combined_args "$@"
    printf '[1/2] 正在实时采样最新心跳 -> %s\n' "$combined_data_file"
    run_sample_to_target "$combined_data_file" "${combined_topic_args[@]}"
    printf '[2/2] 采样完成，开始一次性导入 Ignite (PUBLIC.HB_STATE_TEST)...\n'
    prepare_import "$combined_data_file"
    submit_import_job "$combined_data_file"
    ;;
  run-all)
    parse_combined_args "$@"
    printf '[1/3] 正在实时采样最新心跳 -> %s\n' "$combined_data_file"
    run_sample_to_target "$combined_data_file" "${combined_topic_args[@]}"
    printf '[2/3] 采样完成，准备一次性导入 Ignite (PUBLIC.HB_STATE_TEST)...\n'
    stop_advance_time
    prepare_import "$combined_data_file"
    mkdir -p "$log_dir"
    submit_log="$log_dir/test-import-$(TZ=Asia/Shanghai date +%Y%m%d-%H%M%S)-$$.log"
    set +e
    submit_import_job "$combined_data_file" 2>&1 | tee "$submit_log"
    submit_status=("${PIPESTATUS[@]}")
    set -e
    if [[ "${submit_status[0]}" != 0 ]]; then
      exit "${submit_status[0]}"
    fi
    app_id=$(grep -oE 'application_[0-9]+_[0-9]+' "$submit_log" | tail -n 1 || true)
    if [[ -z "$app_id" ]]; then
      printf '未能从提交日志解析出 Application ID，请检查 %s\n' "$submit_log" >&2
      exit 1
    fi
    wait_for_yarn_app "$app_id"
    printf '[3/3] 导入已完成，后台启动 advance-time...\n'
    start_advance_time_bg
    ;;
  advance-time|release-lock)
    exec "$java_home/bin/java" -Xms32m -Xmx256m -Dfile.encoding=UTF-8 \
      "${java_opens[@]}" \
      -cp "$test_classpath" com.hitachi.yx2602.heartbeat.tools.manual.HeartbeatTestTool "$command" "$@"
    ;;
  stop-advance-time)
    if [[ "$#" != 0 ]]; then
      usage >&2
      exit 2
    fi
    stop_advance_time
    printf 'advance-time 已停止。\n'
    ;;
  -h|--help)
    usage
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac
