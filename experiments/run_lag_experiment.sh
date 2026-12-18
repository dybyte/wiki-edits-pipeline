#!/usr/bin/env bash
# 실험 0: 정상 운영 → compose consumer 정지 → 재시작 순서로 lag이 쌓였다가 해소되는 과정을 숫자로 남긴다.
# Grafana에서 같은 구간을 그래프로 볼 수 있고, 이 스크립트는 그 그래프의 핵심 숫자를 Prometheus에서 뽑는다.
#
#   experiments/run_lag_experiment.sh [정상 구간 초=300] [정지 구간 초=300]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
NORMAL_SEC="${1:-300}"
STOP_SEC="${2:-300}"
RECOVERY_LIMIT_SEC=900
LAG='sum(kafka_consumergroup_lag{consumergroup="raw-loader"})'
INFLOW='sum(rate(kafka_topic_partition_current_offset{topic="wiki.recentchange"}[1m]))'

prom() {
  curl -s -G http://localhost:9090/api/v1/query --data-urlencode "query=$1" \
    | .venv/bin/python -c 'import sys, json; r = json.load(sys.stdin)["data"]["result"]; print(round(float(r[0]["value"][1])) if r else "nan")'
}
now() { date -u +%H:%M:%S; }
wait_sec() { local i; for ((i = 0; i < $1; i++)); do sleep 1; done; }

if ! docker compose ps --status running --services | grep -qx consumer; then
  echo "compose consumer 서비스가 실행 중이어야 합니다: docker compose up -d" >&2
  exit 1
fi
trap 'docker compose start consumer >/dev/null 2>&1 || true' EXIT

echo "[1/4] $(now) UTC 정상 구간 ${NORMAL_SEC}초 관찰 (lag $(prom "$LAG"), 유입 초당 $(prom "$INFLOW")건)"
wait_sec "$NORMAL_SEC"
normal_max="$(prom "max_over_time(${LAG}[${NORMAL_SEC}s:10s])")"
echo "      정상 구간 최대 lag: ${normal_max}"

echo "[2/4] $(now) UTC consumer 정지, ${STOP_SEC}초 대기"
docker compose stop consumer >/dev/null
wait_sec "$STOP_SEC"
wait_sec 15   # kafka-exporter와 Prometheus가 마지막 값을 수집할 시간
peak="$(prom "$LAG")"
echo "      정지 직후 lag: ${peak}"

# 이 컨슈머는 1분 또는 2,000건마다 커밋하므로, 커밋 기준 lag은 정상일 때도 0에서 수천 건까지 톱니 모양으로 오르내린다.
# 그래서 "lag이 0 근처"가 아니라 "정상 구간의 최대 lag 이하로 돌아옴"을 회복으로 본다.
# Prometheus(10초 간격) 대신 Kafka에 직접 물어 2초 간격으로 잰다.
kafka_lag() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group raw-loader 2>/dev/null \
    | awk '$2 == "wiki.recentchange" {sum += $6} END {print sum + 0}'
}
recovery_target="$normal_max"
[[ "$recovery_target" == "nan" || "$recovery_target" -lt 100 ]] && recovery_target=100

echo "[3/4] $(now) UTC consumer 재시작, lag이 정상 구간 최대(${recovery_target}건) 이하로 돌아올 때까지 측정"
restart_epoch="$(date +%s)"
restart_iso="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
docker compose start consumer >/dev/null
recovered=""
while (( $(date +%s) - restart_epoch < RECOVERY_LIMIT_SEC )); do
  wait_sec 2
  current="$(kafka_lag)"
  if [[ "$current" -le "$recovery_target" ]]; then
    recovered="$(( $(date +%s) - restart_epoch ))"
    break
  fi
done

echo "[4/4] 결과"
echo "      정상 구간 최대 lag      : ${normal_max} (커밋 주기만큼 생기는 톱니의 높이)"
echo "      정지 ${STOP_SEC}초 뒤 lag   : ${peak}"
if [[ -n "$recovered" ]]; then
  echo "      정상 범위로 회복        : 재시작 후 약 ${recovered}초 (컨테이너 시작 시간 포함, 2초 간격 측정)"
else
  echo "      ${RECOVERY_LIMIT_SEC}초 안에 정상 범위로 돌아오지 못했습니다." >&2
fi
echo "      재시작 이후 consumer flush 기록:"
docker compose logs --no-log-prefix --since "$restart_iso" consumer | grep "적재" | head -12 | sed 's/^/        /'
