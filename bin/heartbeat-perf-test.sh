#!/usr/bin/env bash
set -eo pipefail

project_dir=/home/xiong/projects/YX2602_FAULTRECOG
flink_home=/opt/flink-1.20.5
java_home=/opt/java11
jar_file="$project_dir/target/heartbeat-reader-0.1.0.jar"
perf_classpath="$jar_file:$flink_home/lib/*"
default_config="$project_dir/config/perf-test.properties"
default_job_name="yx2602-heartbeat3-perf-test"
log_dir="$project_dir/logs"
java_opens=(
  --add-opens=java.base/java.nio=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
  --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.util=ALL-UNNAMED
  --add-opens=java.base/java.io=ALL-UNNAMED
)

usage() {
  cat >&2 <<'EOF'
Usage:
  1) 造数模式：向测试 Topic 灌入模拟压测数据（默认 1 亿条 -> heartbeat3_test）：
     bash bin/heartbeat-perf-test.sh generate [--count 100000000] [--elevators 10000] [--ports 1] [--threads 8] [--topic heartbeat3_test] [--config FILE]

  2) 真实数据拷贝模式：无组只读拷贝源 Topic 最近 N 条真实消息（默认 1000 万条：heartbeat3 -> heartbeat3_test）：
     bash bin/heartbeat-perf-test.sh copy [--from heartbeat3] [--to heartbeat3_test] [--count 10000000] [--config FILE]

  3) 启动 Flink 压测作业（默认从 earliest 常驻消费不停止、每 5 秒自动提交位点，写入 PUBLIC.HB_STATE_PERF_TEST，自动采集监控日志）：
     bash bin/heartbeat-perf-test.sh run [--config FILE] [--job-name yx2602-heartbeat3-perf-test] [--topics LIST] [--bounded] [--keep-table]

  4) 查看压测性能报告（按 Kafka 消息条数统计消费/解析/Ignite写入）：
     bash bin/heartbeat-perf-test.sh report [--job-name yx2602-heartbeat3-perf-test] [--app-id APP_ID] [--minutes 1440] [--simple]
EOF
}

command="${1:-}"
if [[ "$#" -gt 0 ]]; then
  shift
fi

case "$command" in
  generate)
    if [[ ! -r "$jar_file" ]]; then
      printf 'Missing or unreadable jar: %s\n' "$jar_file" >&2
      exit 1
    fi
    exec "$java_home/bin/java" -Xms512m -Xmx2g -Dfile.encoding=UTF-8 \
      -cp "$perf_classpath" com.hitachi.yx2602.heartbeat.tools.perf.HeartbeatPerfDataGenerator "$@"
    ;;
  copy)
    if [[ ! -r "$jar_file" ]]; then
      printf 'Missing or unreadable jar: %s\n' "$jar_file" >&2
      exit 1
    fi
    exec "$java_home/bin/java" -Xms512m -Xmx2g -Dfile.encoding=UTF-8 \
      -cp "$perf_classpath" com.hitachi.yx2602.heartbeat.tools.perf.HeartbeatPerfTopicCopier "$@"
    ;;
  run)
    config_file="$default_config"
    job_name="$default_job_name"
    extra_args=()
    while [[ "$#" -gt 0 ]]; do
      case "$1" in
        --config)
          [[ "$#" -ge 2 && -n "$2" && "$2" != -* ]] || { usage; exit 2; }
          config_file="$2"
          shift 2
          ;;
        --job-name)
          [[ "$#" -ge 2 && -n "$2" && "$2" != -* ]] || { usage; exit 2; }
          job_name="$2"
          shift 2
          ;;
        --topics)
          [[ "$#" -ge 2 && -n "$2" && "$2" != -* ]] || { usage; exit 2; }
          extra_args+=(--topics "$2")
          shift 2
          ;;
        --bounded|--unbounded|--keep-table)
          extra_args+=("$1")
          shift
          ;;
        *)
          usage
          exit 2
          ;;
      esac
    done
    config_name="${config_file##*/}"
    if [[ "$config_file" != /* || ! "$config_name" =~ ^[A-Za-z0-9._-]+$ ]]; then
      printf 'Config must be an absolute path with a simple filename: %s\n' "$config_file" >&2
      exit 2
    fi
    for required_file in "$flink_home/conf/cdh-env.sh" "$config_file" "$jar_file"; do
      if [[ ! -r "$required_file" ]]; then
        printf 'Missing or unreadable file: %s\n' "$required_file" >&2
        exit 1
      fi
    done

    source "$flink_home/conf/cdh-env.sh"
    export JAVA_HOME="$java_home"
    export PATH="$java_home/bin:$PATH"
    mkdir -p "$log_dir"
    submission_log="$log_dir/submit-perf-$(TZ=Asia/Shanghai date +%Y%m%d-%H%M%S)-$$.log"
    flink_java_opts="-Denv.java.opts.all=${java_opens[*]}"

    printf 'Submitting perf test job %s to YARN (target table: PUBLIC.HB_STATE_PERF_TEST)...\n' "$job_name"
    set +e
    "$flink_home/bin/flink" run-application \
      -t yarn-application \
      "-Denv.java.home=$java_home" \
      "-Dcontainerized.master.env.JAVA_HOME=$java_home" \
      "-Dcontainerized.taskmanager.env.JAVA_HOME=$java_home" \
      "$flink_java_opts" \
      "-Dyarn.application.name=$job_name" \
      -Djobmanager.memory.process.size=1024m \
      -Dtaskmanager.memory.process.size=2048m \
      -Dtaskmanager.numberOfTaskSlots=2 \
      -Dclassloader.parent-first-patterns.additional=org.apache.kafka. \
      "-Dyarn.ship-files=$config_file" \
      -c com.hitachi.yx2602.heartbeat.tools.perf.HeartbeatPerfTestJob \
      "$jar_file" --config "$config_name" --job-name "$job_name" "${extra_args[@]}" 2>&1 | tee "$submission_log"
    submission_status=("${PIPESTATUS[@]}")
    set -e
    if [[ "${submission_status[0]}" != 0 ]]; then
      exit "${submission_status[0]}"
    fi

    application_id=$(grep -oE 'application_[0-9]+_[0-9]+' "$submission_log" | tail -n 1 || true)
    rest_url=$(sed -nE 's/.*Found Web Interface ([^ ]+).*/\1/p' "$submission_log" | tail -n 1)
    if [[ -n "$rest_url" && "$rest_url" != http://* && "$rest_url" != https://* ]]; then
      rest_url="http://$rest_url"
    fi
    if [[ -n "$application_id" && -z "$rest_url" ]]; then
      rest_url=$(yarn application -status "$application_id" 2>/dev/null \
        | sed -nE 's/^[[:space:]]*Tracking-URL[[:space:]]*:[[:space:]]*//p' | head -n 1 || true)
    fi
    collector_script="$project_dir/bin/collect-heartbeat-logs.sh"
    if [[ -n "$application_id" && -n "$rest_url" && -r "$collector_script" ]]; then
      if ! bash "$collector_script" "$application_id" "$rest_url"; then
        printf '%s\n' 'Perf test job submitted, but starting log collector failed.' >&2
      fi
    else
      printf 'Perf test job submitted. Start collect-heartbeat-logs.sh manually if needed. Log: %s\n' "$submission_log" >&2
    fi
    printf '查看压测报告命令: bash %s/bin/heartbeat-perf-test.sh report --job-name %s --simple\n' "$project_dir" "$job_name"
    ;;
  report)
    has_job=0
    has_app=0
    has_as_of=0
    for arg in "$@"; do
      case "$arg" in
        --job-name) has_job=1 ;;
        --app-id) has_app=1 ;;
        --as-of-latest) has_as_of=1 ;;
      esac
    done
    report_args=()
    if [[ "$has_job" == 0 && "$has_app" == 0 ]]; then
      report_args+=(--job-name "$default_job_name")
    fi
    if [[ "$has_as_of" == 0 ]]; then
      report_args+=(--as-of-latest)
    fi
    exec bash "$project_dir/bin/report-heartbeat-24h.sh" "${report_args[@]}" "$@"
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
