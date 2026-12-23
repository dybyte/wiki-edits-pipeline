#!/usr/bin/env bash
# 실시간 경로 실험(S0~S4) 스크립트가 같이 쓰는 함수 모음. 직접 실행하지 않고 source로 불러 쓴다.
#
# 비교 방법은 dbt 모델 rpt_stream_vs_batch와 같다: 같은 (위키, 분)에 대해
#   배치 = raw에서 event_id 중복을 빼고 다시 센 값
#   스트림 = stream.edit_counts_1m에서 가장 늦게 나온 값
# 실험 중에는 dbt를 돌리지 않고 raw를 직접 센다. dbt run은 staging의 기준 시각을 바꾸므로
# 매시간 도는 DAG의 run과 test 사이에 끼어들면 대조 테스트가 어긋난다.

ch() {
  # </dev/null: while read 반복문 안에서 불릴 때 docker가 남은 입력 줄을 먹지 않게 한다
  docker compose exec -T clickhouse clickhouse-client --user wiki --password wiki --query "$1" </dev/null
}

wait_sec() { local i; for ((i = 0; i < $1; i++)); do sleep 1; done; }

require_running() {
  local service
  for service in "$@"; do
    if ! docker compose ps --status running --services | grep -qx "$service"; then
      echo "compose ${service} 서비스가 실행 중이어야 합니다: docker compose up -d" >&2
      exit 1
    fi
  done
}

# 시각은 모두 ClickHouse 시계(UTC)로 잰다. 출력 예: 2026-12-19 08:41:00
this_minute() { ch "select toStartOfMinute(now('UTC'))"; }
next_minute() { ch "select toStartOfMinute(now('UTC')) + interval 1 minute"; }
# docker compose logs --since 에 넘길 시각
log_time_now() { date -u '+%Y-%m-%dT%H:%M:%SZ'; }

stream_app_id() { docker compose exec -T stream printenv APPLICATION_ID </dev/null | tr -d '\r'; }
stream_guarantee() { docker compose exec -T stream printenv PROCESSING_GUARANTEE </dev/null | tr -d '\r'; }
stream_settings() {
  docker compose exec -T stream sh -c \
    'echo "application.id=$APPLICATION_ID 처리보장=$PROCESSING_GUARANTEE grace=${WINDOW_GRACE_SEC}초 캐시=${STATESTORE_CACHE_MAX_BYTES:-기본값} 읽기묶음=${MAX_PARTITION_FETCH_BYTES:-기본값}"' \
    </dev/null | tr -d '\r'
}

# 스트림 앱이 아직 처리하지 않은 메시지 수: 원본 토픽과 리파티션 토픽의 (끝 오프셋 - 커밋한 오프셋) 합.
# 브로커에 물어보므로 앱이 꺼져 있어도 잴 수 있다. 커밋 기준이라 at_least_once(30초마다 커밋)에서는
# 정상일 때도 천 건 남짓까지 오르내린다
stream_lag() {
  { docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server localhost:9092 --describe --group "$1" 2>/dev/null </dev/null || true; } \
    | awk '$6 ~ /^[0-9]+$/ {sum += $6; n++} END {print (n ? sum : "nan")}'
}

# 앱이 내보내는 지표 전체 (JMX exporter). 앱이 꺼져 있으면 빈 출력
stream_metrics() { curl -s --max-time 5 http://localhost:9404/metrics || true; }

# 앱 상태. KafkaStreams.State의 순서 번호라서 1이 REBALANCING, 2가 RUNNING이다. 앱이 꺼져 있으면 nan
stream_state() {
  stream_metrics | awk '/^kafka_streams_stream_metrics_client_state[{ ]/ {v = $NF; n++} END {print (n ? v + 0 : "nan")}'
}

# 앱의 컨슈머가 읽을 위치가 토픽 끝에서 몇 건 뒤에 있는지 (원본 토픽과 리파티션 토픽의 파티션 합).
# 컨슈머의 records-lag 지표라서 커밋 주기와 무관하다. 앱이 꺼져 있거나 아직 파티션을 받지 못했으면 nan.
# 이름에 점이 있는 토픽은 점을 밑줄로 바꾼 이름으로도 한 번 더 나오므로 (토픽, 파티션)마다 한 번만 더한다
stream_position_lag() {
  stream_metrics | awk '
    /^kafka_consumer_consumer_fetch_manager_metrics_records_lag\{/ && /StreamThread-[0-9]+-consumer"/ {
      topic = ""; part = ""
      if (match($0, /topic="[^"]*"/)) topic = substr($0, RSTART + 7, RLENGTH - 8)
      if (match($0, /partition="[^"]*"/)) part = substr($0, RSTART + 11, RLENGTH - 12)
      gsub(/\./, "_", topic)
      key = topic "/" part
      if (!(key in seen)) { seen[key] = 1; sum += $NF; n++ }
    }
    END { if (n) printf "%d\n", sum; else print "nan" }'
}

# 앱이 RUNNING이 되고 밀린 것을 다 읽을 때까지 기다린다. 걸린 초를 출력한다.
#   wait_stream_caught_up [최대 초=300] [읽을 위치가 끝에서 이 건수 이하면 따라잡은 것=200]
wait_stream_caught_up() {
  local timeout="${1:-300}" threshold="${2:-200}" started="$SECONDS" state="nan" lag="nan"
  while (( SECONDS - started < timeout )); do
    state="$(stream_state)"
    lag="$(stream_position_lag)"
    if [[ "$state" == "2" && "$lag" != "nan" && "$lag" -le "$threshold" ]]; then
      echo $(( SECONDS - started ))
      return 0
    fi
    wait_sec 2
  done
  echo "앱이 ${timeout}초 안에 따라잡지 못했습니다 (상태 ${state}, 읽을 위치의 lag ${lag})" >&2
  return 1
}

# 늦게 와서(창이 닫힌 뒤) 버린 레코드 수. Kafka Streams가 버릴 때마다 남기는 경고 로그를 센다.
# 지표(dropped-records-total)는 앱이 다시 뜨면 0부터 시작하지만 컨테이너 로그는 재시작해도 이어진다
dropped_late_since() {
  docker compose logs --no-log-prefix --since "$1" stream 2>/dev/null </dev/null \
    | grep -c 'Skipping record for expired window' || true
}

# 지금 떠 있는 앱이 시작한 뒤로 버린 레코드 수. Kafka Streams의 dropped-records-total 지표이고,
# JMX exporter는 이름 끝의 total을 떼고 내보낸다
dropped_metric() {
  stream_metrics \
    | awk '/^kafka_streams_stream_task_metrics_dropped_records[{ ]/ {sum += $NF; n++} END {print (n ? sum : "nan")}'
}

# (위키, 분)별로 배치와 스트림의 값을 나란히 놓는 CTE. 뒤에 select ... from merged 를 붙여 쓴다.
#   comparison_cte <시작 창(포함)> <끝 창(제외)>
comparison_cte() {
  cat <<SQL
with
batch as (
    -- staging(stg_recentchange)과 같은 규칙: event_id 중복 제거, canary 제외, 위키백과 일반 문서의 edit/new
    select
        JSONExtractString(r.payload, 'wiki')                 as wiki,
        toStartOfMinute(toDateTime(r.event_ts, 'UTC'))       as window_start,
        uniqExact(r.event_id)                                as edits
    from raw.raw_recentchange as r
    where r.event_ts >= toDateTime('$1', 'UTC') and r.event_ts < toDateTime('$2', 'UTC')
      and JSONExtractString(r.payload, 'meta', 'domain') != 'canary'
      and JSONExtractString(r.payload, 'type') in ('edit', 'new')
      and endsWith(JSONExtractString(r.payload, 'server_name'), '.wikipedia.org')
      and JSONExtract(r.payload, 'namespace', 'Nullable(Int32)') = 0
      and JSONHas(r.payload, 'wiki')
    group by wiki, window_start
),
stream as (
    select
        toString(s.wiki)                                     as wiki,
        toDateTime(s.window_start, 'UTC')                    as window_start,
        argMax(s.edit_count, (s.emitted_at, s.kafka_offset)) as edits,
        -- 앱이 이 창의 결과를 토픽에 몇 번 썼는지. 행 수가 아니라 토픽 위치로 센다
        uniqExact(s.kafka_partition, s.kafka_offset)         as copies,
        uniqExact(s.edit_count)                              as distinct_values
    from stream.edit_counts_1m as s
    where s.window_start >= toDateTime('$1', 'UTC') and s.window_start < toDateTime('$2', 'UTC')
    group by wiki, window_start
),
merged as (
    select
        wiki, window_start,
        sum(b) as batch_edits, sum(s) as stream_edits, sum(c) as copies, max(d) as distinct_values
    from (
        select wiki, window_start, edits as b, toUInt64(0) as s, toUInt64(0) as c, toUInt64(0) as d from batch
        union all
        select wiki, window_start, toUInt64(0) as b, edits as s, copies as c, distinct_values as d from stream
    )
    group by wiki, window_start
)
SQL
}

# 비교 결과를 출력하고, 판정에 쓸 숫자를 전역 변수에 담는다.
#   print_comparison <시작 창(포함)> <끝 창(제외)>
print_comparison() {
  local from="$1" to="$2"
  read -r CMP_WINDOWS CMP_BATCH CMP_STREAM CMP_DIFFERENT CMP_OVER_WINDOWS CMP_OVER_SUM \
          CMP_UNDER_WINDOWS CMP_UNDER_SUM CMP_MISSING CMP_MULTI_COPY CMP_COPIES_DIFFER <<<"$(ch "
    $(comparison_cte "$from" "$to")
    select
        count(), sum(batch_edits), sum(stream_edits),
        countIf(stream_edits != batch_edits),
        countIf(stream_edits > batch_edits), sumIf(stream_edits - batch_edits, stream_edits > batch_edits),
        countIf(stream_edits < batch_edits), sumIf(batch_edits - stream_edits, stream_edits < batch_edits),
        countIf(copies = 0), countIf(copies > 1), countIf(distinct_values > 1)
    from merged
    format TSV")"

  echo "      비교 구간: ${from} 이상 ${to} 미만 (UTC, 창의 시작 기준)"
  echo "      비교한 (위키, 분) ${CMP_WINDOWS}개 / 편집 수 합계: 배치 ${CMP_BATCH}, 스트림 ${CMP_STREAM}"
  echo "      값이 다른 (위키, 분): ${CMP_DIFFERENT}개"
  echo "        스트림이 더 셈: ${CMP_OVER_WINDOWS}개, 합 ${CMP_OVER_SUM}건"
  echo "        스트림이 덜 셈: ${CMP_UNDER_WINDOWS}개, 합 ${CMP_UNDER_SUM}건 (그중 스트림에 아예 없는 창 ${CMP_MISSING}개)"
  echo "      결과가 두 번 이상 나온 창: ${CMP_MULTI_COPY}개 (그중 값이 서로 다른 창 ${CMP_COPIES_DIFFER}개)"

  if [[ "$CMP_DIFFERENT" -gt 0 || "$CMP_MULTI_COPY" -gt 0 ]]; then
    echo "      다른 창 (최대 15개, 차이가 큰 순):"
    ch "
      $(comparison_cte "$from" "$to")
      select
          concat('        ', toString(window_start), ' ', wiki,
                 ' 배치 ', toString(batch_edits), ' 스트림 ', toString(stream_edits),
                 ' 사본 ', toString(copies))
      from merged
      where stream_edits != batch_edits or copies > 1
      order by abs(toInt64(stream_edits) - toInt64(batch_edits)) desc, window_start, wiki
      limit 15
      format TSVRaw"
  fi
}
