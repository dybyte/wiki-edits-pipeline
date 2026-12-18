#!/usr/bin/env bash
# 실험 1a: 적재 중 아무 때나 compose consumer를 SIGKILL(kill -9과 같음)로 죽이고 30초 뒤 다시 켠다.
# 실험 1c: 같은 방식으로 SIGTERM(docker compose stop과 같은 정상 종료 신호)을 보낸다.
# 실험 구간에 Kafka에 들어온 오프셋 범위와 raw에 적재된 오프셋을 파티션별로 맞춰 보아 유실·중복을 센다.
#
#   experiments/run_random_kill_experiment.sh [반복 횟수=5] [신호=SIGKILL]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
ROUNDS="${1:-5}"
SIGNAL="${2:-SIGKILL}"
LAG='sum(kafka_consumergroup_lag{consumergroup="raw-loader"})'

ch() {
  # </dev/null: 아래 while read 반복문 안에서 불릴 때 docker가 남은 입력 줄(다음 파티션)을 먹지 않게 한다
  docker compose exec -T clickhouse clickhouse-client --user wiki --password wiki --query "$1" </dev/null
}
prom() {
  curl -s -G http://localhost:9090/api/v1/query --data-urlencode "query=$1" \
    | .venv/bin/python -c 'import sys, json; r = json.load(sys.stdin)["data"]["result"]; print(round(float(r[0]["value"][1])) if r else "nan")'
}
end_offsets() {
  # 출력: "파티션 끝오프셋" 줄들
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic wiki.recentchange \
    | awk -F: '{print $2, $3}'
}
wait_sec() { local i; for ((i = 0; i < $1; i++)); do sleep 1; done; }

for service in producer consumer; do
  if ! docker compose ps --status running --services | grep -qx "$service"; then
    echo "compose ${service} 서비스가 실행 중이어야 합니다: docker compose up -d" >&2
    exit 1
  fi
done
trap 'docker compose start producer consumer >/dev/null 2>&1 || true' EXIT

start_offsets="$(end_offsets)"
echo "[1/4] 시작 오프셋 (파티션 끝오프셋):"; echo "$start_offsets" | sed 's/^/      /'

echo "[2/4] ${ROUNDS}회 무작위 ${SIGNAL}"
for ((round = 1; round <= ROUNDS; round++)); do
  delay=$(( RANDOM % 71 + 20 ))   # 20~90초 사이 아무 때나
  wait_sec "$delay"
  echo "      #${round}: ${delay}초 뒤 ${SIGNAL}, 그 순간 lag $(prom "$LAG")"
  docker compose kill -s "$SIGNAL" consumer >/dev/null
  wait_sec 30
  docker compose start consumer >/dev/null
done

echo "[3/4] producer를 멈춰 끝 지점을 고정하고, consumer가 다 따라잡을 때까지 기다립니다"
docker compose stop producer >/dev/null
end="$(end_offsets)"
for ((i = 0; i < 36; i++)); do   # 1분 flush 조건이 있으므로 최대 3분 기다린다
  wait_sec 5
  committed_lag="$(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group raw-loader 2>/dev/null \
    | awk '$2 == "wiki.recentchange" {sum += $6} END {print sum + 0}')"
  [[ "$committed_lag" == "0" ]] && break
done
echo "      종료 오프셋:"; echo "$end" | sed 's/^/      /'
docker compose start producer >/dev/null

echo "[4/4] 파티션별로 Kafka 오프셋 범위와 raw 적재를 비교합니다"
total_expected=0; total_distinct=0; total_rows=0
while read -r partition start_offset; do
  end_offset="$(echo "$end" | awk -v p="$partition" '$1 == p {print $2}')"
  expected=$(( end_offset - start_offset ))
  read -r rows distinct <<<"$(ch "
    select count(), uniqExact(kafka_offset)
    from raw.raw_recentchange
    where kafka_partition = ${partition}
      and kafka_offset >= ${start_offset} and kafka_offset < ${end_offset}
    format TSV")"
  echo "      파티션 ${partition}: Kafka ${expected}건, raw에 있는 서로 다른 오프셋 ${distinct}개, raw 행 ${rows}개"
  total_expected=$(( total_expected + expected ))
  total_distinct=$(( total_distinct + distinct ))
  total_rows=$(( total_rows + rows ))
done <<<"$start_offsets"

lost=$(( total_expected - total_distinct ))
duplicated=$(( total_rows - total_distinct ))
echo "      합계: Kafka ${total_expected}건, 유실 ${lost}건, 중복 ${duplicated}건"
if [[ "$lost" -ne 0 ]]; then
  echo "FAIL: 유실이 있습니다." >&2
  exit 1
fi
echo "PASS: ${ROUNDS}회 ${SIGNAL} 동안 유실 0건 (중복 ${duplicated}건은 staging에서 제거됨)"
