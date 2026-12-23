-- 실시간 경로(Kafka Streams)와 배치 경로(staging)가 센 위키별 1분 편집 수를 나란히 놓는다.
-- 한 행 = (분, 위키). 두 경로는 같은 Kafka 토픽을 읽으므로 값이 같아야 한다. 다르면 어느 한쪽이 틀렸다.
--
-- 비교하는 범위
--   시작: 스트림 앱이 처음 결과를 낸 창의 다음 분부터.
--         앱은 처음 뜰 때 토픽의 끝에서 읽기 시작하므로 첫 분은 일부만 센다.
--   끝:   이번 dbt run의 기준 시각(stg_run_cutoff)보다 5분 넘게 전에 끝난 창까지.
--         스트림 결과는 창이 끝나고 grace(30초)가 지나야 나오고, 배치 쪽 컨슈머는 최대 1분 간격으로 적재한다.
--         양쪽이 다 도착하기 전에 비교하면 맞는 값을 틀렸다고 하게 된다.
--
-- 스트림 테이블은 같은 창의 결과가 여러 번 와도 모두 남긴다. 여기서는 가장 늦게 나온 값을 쓰고,
-- 앱이 몇 번 냈는지(stream_copies)와 값이 서로 달랐는지(stream_copies_differ)를 같이 남긴다.
--
-- 한쪽에만 있는 (분, 위키)는 없는 쪽이 0이다. 편집이 0건인 분은 어느 쪽에도 행이 생기지 않으므로
-- 0은 "그 경로가 이 분을 세지 못했다"는 뜻이다.

{{ config(
    materialized='table',
    order_by='(window_start, wiki)'
) }}

with stream_windows as (
    select
        toString(s.wiki)                                  as wiki,
        toDateTime(s.window_start, 'UTC')                 as window_start,
        -- 가장 늦게 나온 사본. 나온 시각이 같으면 토픽에서 뒤에 있는 것
        argMax(s.edit_count, (s.emitted_at, s.kafka_offset)) as stream_edit_count,
        -- 앱이 이 창의 결과를 토픽에 몇 번 썼는지. 행 수가 아니라 토픽 위치로 센다
        -- (ClickHouse가 같은 메시지를 다시 읽어 행이 늘어도 앱이 두 번 낸 것으로 세지 않는다)
        uniqExact(s.kafka_partition, s.kafka_offset)      as stream_copies,
        toUInt8(uniqExact(s.edit_count) > 1)              as stream_copies_differ,
        max(s.emitted_at)                                 as stream_emitted_at
    from {{ source('stream', 'edit_counts_1m') }} as s
    group by wiki, window_start
),

batch_minutes as (
    select
        assumeNotNull(b.wiki)                             as wiki,
        toStartOfMinute(toDateTime(b.event_ts, 'UTC'))    as window_start,
        count()                                           as batch_edit_count
    from {{ ref('stg_recentchange') }} as b
    -- wiki가 없는 이벤트는 스트림에서도 세지 않는다 (키로 쓸 값이 없다)
    where b.is_article_edit and b.wiki is not null
    group by wiki, window_start
),

-- full outer join 대신 두 쪽을 쌓아서 다시 묶는다. 한쪽에만 있는 행도 빠지지 않는다
both_sides as (
    select
        wiki, window_start,
        batch_edit_count,
        toUInt64(0)                                       as stream_edit_count,
        toUInt64(0)                                       as stream_copies,
        toUInt8(0)                                        as stream_copies_differ,
        cast(null as Nullable(DateTime64(3, 'UTC')))      as stream_emitted_at
    from batch_minutes

    union all

    select
        wiki, window_start,
        toUInt64(0)                                       as batch_edit_count,
        stream_edit_count,
        stream_copies,
        stream_copies_differ,
        cast(stream_emitted_at as Nullable(DateTime64(3, 'UTC'))) as stream_emitted_at
    from stream_windows
),

merged as (
    select
        window_start,
        wiki,
        sum(batch_edit_count)                             as batch_edit_count,
        sum(stream_edit_count)                            as stream_edit_count,
        sum(stream_copies)                                as stream_copies,
        max(stream_copies_differ)                         as stream_copies_differ,
        max(stream_emitted_at)                            as stream_emitted_at
    from both_sides
    group by window_start, wiki
)

select
    window_start,
    wiki,
    batch_edit_count,
    stream_edit_count,
    toInt64(stream_edit_count) - toInt64(batch_edit_count) as diff,   -- 양수면 스트림이 더 셌다
    stream_copies,
    stream_copies_differ,
    stream_emitted_at
from merged
where
    -- 스트림 테이블이 비어 있으면 minOrNull이 NULL이라 조건이 거짓이 되고, 비교할 행이 없다.
    -- min을 쓰면 빈 테이블에서 1970-01-01이 나와 배치의 모든 분이 "스트림에 없음"으로 잡힌다
    window_start >= (
        select toDateTime(minOrNull(window_start), 'UTC') + interval 1 minute
        from {{ source('stream', 'edit_counts_1m') }}
    )
    -- 창의 끝(시작 + 1분)이 기준 시각보다 5분 넘게 전이어야 한다
    and window_start <= (
        select toDateTime(ingested_through, 'UTC') - interval 6 minute
        from {{ ref('stg_run_cutoff') }}
    )
