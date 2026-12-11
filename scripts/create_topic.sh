#!/usr/bin/env bash
set -euo pipefail

topic="${MQ_TOPIC:-DishSyncLab20261211_R1}"
namesrv="${MQ_NAMESRV:-172.30.82.11:9876}"
broker_addr="${MQ_BROKER_ADDR:-172.30.82.12:10911}"
broker_container="${MQ_BROKER_CONTAINER:-rocketmq-lab-20261128-broker-1}"
rocketmq_home="${MQ_HOME:-/home/rocketmq/rocketmq-5.3.2}"

if [[ ! "$topic" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,126}$ ]]; then
  printf 'Invalid explicit MQ_TOPIC: %s\n' "$topic" >&2
  exit 2
fi
command -v docker >/dev/null

admin() {
  local output
  if ! output="$(docker exec -u 3000 "$broker_container" java -Xms64m -Xmx128m -Xmn32m \
    -cp "$rocketmq_home/conf:$rocketmq_home/lib/*" \
    org.apache.rocketmq.tools.command.MQAdminStartup "$@" 2>&1)"; then
    printf '%s\n' "$output" >&2
    return 1
  fi
  # MQAdmin 5.3.2 can print a caught exception while Java exits with code zero.
  if grep -Eq '(Exception|Error):|^usage:|The sub command .* not exist' <<< "$output"; then
    printf '%s\n' "$output" >&2
    return 1
  fi
  printf '%s\n' "$output"
}

# Fail closed: a failed read must never be treated as an absent topic.
if ! topic_list="$(admin topicList -n "$namesrv")"; then
  printf 'Cannot read NameServer topics; no topic was created or changed.\n' >&2
  exit 1
fi
topic_list="${topic_list//$'\r'/}"
if [[ -z "${topic_list//[[:space:]]/}" ]]; then
  printf 'Topic list is empty; cannot verify an active broker, so no change was made.\n' >&2
  exit 1
fi
if grep -Fxq -- "$topic" <<< "$topic_list"; then
  printf 'Topic already exists; its configuration is unchanged: %s\n' "$topic"
  admin topicRoute -n "$namesrv" -t "$topic"
  exit 0
fi

printf 'Creating only the explicit lab topic: %s\n' "$topic"
admin updateTopic -n "$namesrv" -b "$broker_addr" -t "$topic" -r 4 -w 4
admin topicRoute -n "$namesrv" -t "$topic"
