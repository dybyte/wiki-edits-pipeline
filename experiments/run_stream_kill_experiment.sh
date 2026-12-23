#!/usr/bin/env bash
# 실험 S1·S2: 스트림 앱을 처리 도중 아무 때나 SIGKILL로 죽이고 30초 뒤 다시 켠다. 여러 번 반복한 뒤
# 그 구간의 위키별 1분 편집 수를 배치와 비교한다.
#
#   S1 (기본 설정, exactly_once_v2):
#     experiments/run_stream_kill_experiment.sh [반복 횟수=5] [신호=SIGKILL]
#   S2 (at_least_once, 상태 저장소 캐시 끔). 새 application.id로 앱을 다시 만든 뒤 몇 분 두었다가 실행한다:
#     STREAM_APPLICATION_ID=wiki-edit-counts-alos STREAM_PROCESSING_GUARANTEE=at_least_once \
#       STREAM_CACHE_MAX_BYTES=0 docker compose up -d stream
#     experiments/run_stream_kill_experiment.sh
#
# 보는 숫자
#   스트림이 더 셈          같은 이벤트를 두 번 센 것. exactly_once_v2에서는 0이어야 한다
#   결과가 두 번 이상 나온 창  같은 창의 결과를 다시 내보낸 것. exactly_once_v2에서는 0이어야 한다
#   스트림이 덜 셈          늦어서 버린 레코드. 처리 보장과는 다른 문제다 (재시작 뒤 밀린 것을 읽는 동안 순서가 섞인다).
#                        버린 레코드는 한 건마다 경고 로그가 남는다. 덜 센 건수가 경고 로그 수보다 많으면
#                        경고 없이 빠진 것이 있다는 뜻이라 exactly_once_v2에서는 실패로 본다
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source experiments/stream_common.sh

ROUNDS="${1:-5}"
SIGNAL="${2:-SIGKILL}"

require_running producer consumer stream clickhouse
guarantee="$(stream_guarantee)"
settings="$(stream_settings)"
trap 'docker compose start stream >/dev/null 2>&1 || true' EXIT

log_since="$(log_time_now)"
from="$(next_minute)"
echo "[1/4] 설정: ${settings}"
echo "      비교를 시작할 창: ${from}"

echo "[2/4] ${ROUNDS}회 무작위 ${SIGNAL}"
for ((round = 1; round <= ROUNDS; round++)); do
  delay=$(( RANDOM % 71 + 20 ))   # 20~90초 사이 아무 때나
  wait_sec "$delay"
  # kill 명령이 돌아오는 데 몇 초가 걸리므로 시각은 보내기 직전에 잰다
  killed_at="$(ch "select toString(now('UTC'))")"
  docker compose kill -s "$SIGNAL" stream >/dev/null
  wait_sec 30
  docker compose start stream >/dev/null
  took="$(wait_stream_caught_up)"
  echo "      #${round}: ${delay}초 뒤 ${SIGNAL} (${killed_at}), 30초 뒤 재시작, 그 뒤 ${took}초 만에 RUNNING이 되어 밀린 것을 다 읽음"
done

echo "[3/4] 1분 더 돌린 뒤, 마지막 창이 닫히고 양쪽이 적재할 때까지 3분 기다립니다"
wait_sec 60
to="$(this_minute)"
wait_sec 180

echo "[4/4] 스트림과 배치 비교"
print_comparison "$from" "$to"
dropped="$(dropped_late_since "$log_since")"
echo "      늦어서 버린 레코드 (앱 경고 로그 수): ${dropped}건"

if [[ "$guarantee" != "exactly_once_v2" ]]; then
  echo "측정만 합니다 (처리보장=${guarantee}). 스트림이 더 센 ${CMP_OVER_SUM}건과 다시 나온 창 ${CMP_MULTI_COPY}개가 이 설정의 결과입니다."
  exit 0
fi
if [[ "$CMP_OVER_SUM" -ne 0 || "$CMP_MULTI_COPY" -ne 0 ]]; then
  echo "FAIL: exactly_once_v2인데 두 번 센 이벤트(${CMP_OVER_SUM}건)나 다시 나온 창(${CMP_MULTI_COPY}개)이 있습니다." >&2
  exit 1
fi
if [[ "$CMP_UNDER_SUM" -gt "$dropped" ]]; then
  echo "FAIL: 스트림이 덜 센 ${CMP_UNDER_SUM}건 중 늦어서 버린 레코드(경고 로그)는 ${dropped}건뿐입니다. 나머지는 경고 없이 빠졌습니다 (스트림에 아예 없는 창 ${CMP_MISSING}개)." >&2
  exit 1
fi
echo "PASS: ${ROUNDS}회 ${SIGNAL} 동안 두 번 센 이벤트 0건, 다시 나온 창 0개, 경고 없이 빠진 것 0건 (덜 센 ${CMP_UNDER_SUM}건, 늦어서 버린 레코드 ${dropped}건)"
