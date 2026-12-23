#!/usr/bin/env bash
# 실험 S4: 프로듀서를 아무 때나 SIGKILL로 죽이고 10초 뒤 다시 켠다.
# 프로듀서는 5초마다 "어디까지 보냈는지"를 저장하므로, 다시 뜨면 마지막 저장 뒤에 보낸 이벤트를 한 번 더 보낸다.
# 그러면 같은 이벤트가 Kafka 토픽에 두 번 들어간다. 배치는 staging에서 event_id로 거르지만
# 스트림 앱은 거르지 않으므로, 토픽 안의 중복만큼 스트림이 더 세는지 확인한다.
#
#   experiments/run_producer_kill_experiment.sh [반복 횟수=5]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source experiments/stream_common.sh

ROUNDS="${1:-5}"

end_offsets() {
  # 출력: "파티션 끝오프셋" 줄들
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic wiki.recentchange </dev/null \
    | awk -F: '{print $2, $3}'
}

require_running producer consumer stream clickhouse
settings="$(stream_settings)"
trap 'docker compose start producer >/dev/null 2>&1 || true' EXIT

from="$(next_minute)"
start_offsets="$(end_offsets)"
echo "[1/4] 설정: ${settings}"
echo "      비교를 시작할 창: ${from}"
echo "      시작 오프셋 (파티션 끝오프셋):"; echo "$start_offsets" | sed 's/^/      /'

echo "[2/4] 프로듀서 ${ROUNDS}회 무작위 SIGKILL"
for ((round = 1; round <= ROUNDS; round++)); do
  delay=$(( RANDOM % 71 + 20 ))   # 20~90초 사이 아무 때나
  wait_sec "$delay"
  # kill 명령이 돌아오는 데 몇 초가 걸리므로 시각은 보내기 직전에 잰다
  killed_at="$(ch "select toString(now('UTC'))")"
  docker compose kill -s SIGKILL producer >/dev/null
  echo "      #${round}: ${delay}초 뒤 SIGKILL (${killed_at})"
  wait_sec 10
  docker compose start producer >/dev/null
done

echo "[3/4] 1분 더 돌린 뒤, 마지막 창이 닫히고 양쪽이 적재할 때까지 3분 기다립니다"
wait_sec 60
to="$(this_minute)"
end="$(end_offsets)"
wait_sec 180

echo "[4/4] 토픽 안의 중복과 스트림·배치 차이"
# 실험 구간에 토픽에 들어온 메시지를 raw에서 오프셋 범위로 고른다
ranges=""
expected=0
while read -r partition start_offset; do
  end_offset="$(echo "$end" | awk -v p="$partition" '$1 == p {print $2}')"
  expected=$(( expected + end_offset - start_offset ))
  ranges="${ranges:+$ranges or }(kafka_partition = ${partition} and kafka_offset >= ${start_offset} and kafka_offset < ${end_offset})"
done <<<"$start_offsets"

read -r messages events article_messages article_events <<<"$(ch "
  select
      uniqExact(kafka_partition, kafka_offset),
      uniqExact(event_id),
      uniqExactIf((kafka_partition, kafka_offset), is_article),
      uniqExactIf(event_id, is_article)
  from (
      select
          kafka_partition, kafka_offset, event_id,
          JSONExtractString(payload, 'meta', 'domain') != 'canary'
          and JSONExtractString(payload, 'type') in ('edit', 'new')
          and endsWith(JSONExtractString(payload, 'server_name'), '.wikipedia.org')
          and JSONExtract(payload, 'namespace', 'Nullable(Int32)') = 0
          and JSONHas(payload, 'wiki') as is_article
      from raw.raw_recentchange
      where ${ranges}
  )
  format TSV")"
echo "      토픽에 들어온 메시지 ${expected}건 중 raw에 ${messages}건, 서로 다른 이벤트 ${events}개"
echo "      토픽 안 중복 사본: 전체 $(( messages - events ))건, 그중 위키백과 문서 편집 $(( article_messages - article_events ))건"
if [[ "$messages" -ne "$expected" ]]; then
  echo "      주의: raw에 아직 다 들어오지 않았습니다. 컨슈머 상태를 확인하고 experiments/compare_stream_batch.sh로 다시 비교하세요." >&2
fi

print_comparison "$from" "$to"
echo "측정만 합니다. 스트림이 더 센 ${CMP_OVER_SUM}건이 토픽 안 편집 중복 $(( article_messages - article_events ))건과 같으면 차이는 모두 프로듀서 재전송 때문입니다."
