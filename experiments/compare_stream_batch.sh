#!/usr/bin/env bash
# 실험 S0: 아무것도 건드리지 않은 구간에서 스트림과 배치의 위키별 1분 편집 수가 같은지 본다.
# 다른 실험 뒤에 특정 구간만 다시 볼 때도 쓴다.
#
#   experiments/compare_stream_batch.sh                       # 스트림이 처음 결과를 낸 다음 분 ~ 6분 전
#   experiments/compare_stream_batch.sh '2026-12-19 08:00:00' '2026-12-19 09:00:00'   # UTC, 끝은 포함하지 않는다
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source experiments/stream_common.sh

require_running clickhouse

# 기본 구간. 시작: 앱이 처음 뜬 분은 일부만 세므로 그다음 분부터.
# 끝: 창이 닫히고(1분 + grace) 양쪽이 ClickHouse에 들어올 시간을 두고 6분 전까지
from="${1:-$(ch "select toDateTime(min(window_start), 'UTC') + interval 1 minute from stream.edit_counts_1m")}"
to="${2:-$(ch "select toStartOfMinute(now('UTC')) - interval 6 minute")}"

if [[ "$(ch "select count() from stream.edit_counts_1m")" == "0" ]]; then
  echo "stream.edit_counts_1m이 비어 있습니다. 스트림 앱이 결과를 낸 뒤에 실행하세요." >&2
  exit 1
fi

if docker compose ps --status running --services | grep -qx stream; then
  echo "지금 설정: $(stream_settings)"
fi
print_comparison "$from" "$to"

if [[ "$CMP_WINDOWS" -eq 0 ]]; then
  echo "비교할 창이 없습니다 (구간을 확인하세요)." >&2
  exit 1
fi
if [[ "$CMP_DIFFERENT" -eq 0 && "$CMP_MULTI_COPY" -eq 0 ]]; then
  echo "PASS: 스트림과 배치가 ${CMP_WINDOWS}개 (위키, 분) 모두에서 같고, 결과는 창마다 한 번씩만 나왔습니다."
else
  echo "FAIL: 값이 다른 창 ${CMP_DIFFERENT}개, 결과가 두 번 이상 나온 창 ${CMP_MULTI_COPY}개" >&2
  exit 1
fi
