#!/usr/bin/env bash
set -eo pipefail

project_dir=/home/xiong/projects/YX2602_FAULTRECOG
flink_home=/opt/flink-1.20.5
java_home=/opt/java11
jar_file="$project_dir/target/heartbeat-reader-0.1.0.jar"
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
    'Usage: bash bin/heartbeat-test.sh sample [--topics LIST] [--config FILE] [--output FILE]' \
    '       bash bin/heartbeat-test.sh import [/absolute/path/data.txt]' \
    '       bash bin/heartbeat-test.sh advance-time [--config FILE]' \
    '       bash bin/heartbeat-test.sh release-lock --confirm-stopped [--config FILE]'
}

command="${1:-}"
if [[ "$#" -gt 0 ]]; then
  shift
fi

case "$command" in
  sample)
    exec "$java_home/bin/java" -Xms32m -Xmx512m -Dfile.encoding=UTF-8 \
      -cp "$test_classpath" com.hitachi.yx2602.heartbeat.HeartbeatTestTool sample "$@"
    ;;
  import)
    if [[ "$#" -gt 1 ]]; then
      printf '%s\n' 'Usage: bash bin/heartbeat-test.sh import [/absolute/path/data.txt]' >&2
      exit 2
    fi
    data_file="${1:-$project_dir/data.txt}"
    index_file="$data_file.index"
    config_file="$project_dir/config/local.properties"
    data_name="${data_file##*/}"
    if [[ "$data_file" != /* || ! "$data_name" =~ ^[A-Za-z0-9._-]+$ || "$data_name" == local.properties ]]; then
      printf '%s\n' 'Data must be an absolute path with a simple filename distinct from local.properties.' >&2
      exit 2
    fi
    for required_file in "$data_file" "$index_file" "$config_file" "$jar_file"; do
      if [[ ! -r "$required_file" ]]; then
        printf 'Missing or unreadable: %s\n' "$required_file" >&2
        exit 1
      fi
    done
    flink_java_opts="-Denv.java.opts.all=${java_opens[*]}"
    source "$flink_home/conf/cdh-env.sh"
    export JAVA_HOME="$java_home"
    export PATH="$java_home/bin:$PATH"

    "$java_home/bin/java" -Xmx256m -Dfile.encoding=UTF-8 "${java_opens[@]}" \
      -cp "$test_classpath" com.hitachi.yx2602.heartbeat.HeartbeatTestTool recover-lock --config "$config_file"

    exec "$flink_home/bin/flink" run-application \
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
      -c com.hitachi.yx2602.heartbeat.HeartbeatFileTestJob \
      "$jar_file" --config local.properties --data "$data_name"
    ;;
  advance-time|release-lock)
    exec "$java_home/bin/java" -Xms32m -Xmx256m -Dfile.encoding=UTF-8 \
      "${java_opens[@]}" \
      -cp "$test_classpath" com.hitachi.yx2602.heartbeat.HeartbeatTestTool "$command" "$@"
    ;;
  -h|--help)
    usage
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac
