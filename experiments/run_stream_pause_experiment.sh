#!/usr/bin/env bash
# 실험 S3: 스트림 앱을 정상 종료로 멈췄다가 다시 켠다. 밀린 이벤트를 한꺼번에 따라잡는 동안
# 창이 닫힌 뒤에 도착해 버려지는 레코드가 얼마나 되는지, 그래서 배치와 얼마나 달라지는지 잰다.
#
#   기본 설정 (grace 30초):
#     experiments/run_stream_pause_experiment.sh [정지 초=600]
#   grace 0초와 비교. 새 application.id로 앱을 다시 만든 뒤 몇 분 두었다가 실행한다:
#     STREAM_APPLICATION_ID=wiki-edit-counts-grace0 STREAM_GRACE_SEC=0 docker compose up -d stream
#     experiments/run_stream_pause_experiment.sh
#
# 왜 버려지나: 원본 토픽은 파티션이 3개이고 앱은 파티션별로 묶음을 가져와 처리한다.
# 실시간일 때는 묶음이 작아 시각 순서가 거의 유지되지만, 밀린 것을 읽을 때는 한 파티션의 1분치를 먼저 처리하고
# 다른 파티션의 같은 1분치를 그다음에 처리한다. 뒤에 처리한 쪽은 이미 닫힌 창에 속해 버려진다.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source experiments/stream_common.sh

PAUSE_SEC="${1:-600}"

require_running producer consumer stream clickhouse
group="$(stream_app_id)"
settings="$(stream_settings)"
trap 'docker compose start stream >/dev/null 2>&1 || true' EXIT

log_since="$(log_time_now)"
from="$(next_minute)"
echo "[1/4] 설정: ${settings}"
echo "      비교를 시작할 창: ${from}"
wait_sec 60   # 멈추기 전 정상 구간을 1분 넘게 포함한다

echo "[2/4] 앱을 ${PAUSE_SEC}초 멈춥니다 (docker compose stop, 정상 종료)"
docker compose stop stream >/dev/null
stopped_at="$(ch "select toString(now('UTC'))")"
wait_sec "$PAUSE_SEC"
backlog="$(stream_lag "$group")"
docker compose start stream >/dev/null
started_at="$(ch "select toString(now('UTC'))")"
took="$(wait_stream_caught_up)"
echo "      멈춤 ${stopped_at} ~ 재시작 ${started_at}, 밀린 메시지 ${backlog}건, 재시작 뒤 ${took}초 만에 RUNNING이 되어 밀린 것을 다 읽음"

echo "[3/4] 1분 더 돌린 뒤, 마지막 창이 닫히고 양쪽이 적재할 때까지 3분 기다립니다"
wait_sec 60
to="$(this_minute)"
wait_sec 180

echo "[4/4] 스트림과 배치 비교"
print_comparison "$from" "$to"
dropped="$(dropped_late_since "$log_since")"
echo "      늦어서 버린 레코드 (앱 경고 로그 수): ${dropped}건 / 지표 dropped-records-total: $(dropped_metric)"
echo "측정만 합니다. 늦어서 버린 ${dropped}건이 스트림이 덜 센 ${CMP_UNDER_SUM}건과 같으면 차이는 모두 늦은 레코드 때문입니다."
