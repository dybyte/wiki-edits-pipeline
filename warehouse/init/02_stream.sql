-- stream 계층: Kafka Streams 앱이 wiki.edit_counts_1m 토픽에 쓴 위키별 1분 편집 수를 받는다.
--
-- Kafka 엔진 테이블은 데이터를 담지 않는 구독자다. materialized view가 읽은 메시지를 MergeTree 테이블로 옮긴다.
-- 같은 창의 결과가 여러 번 와도 모두 남긴다 (raw와 같은 방식). 하나를 고르는 건 dbt가 한다.
-- 그래야 실험 S1·S2에서 같은 창이 몇 번, 어떤 값으로 나왔는지 셀 수 있다.
--
-- 이 파일은 ClickHouse volume이 비어 있을 때(처음 뜰 때)만 자동으로 실행된다.
-- 이미 데이터가 있는 환경에서는 stream/README.md의 명령으로 한 번 직접 실행한다. 다시 실행해도 안전하다.
create database if not exists stream;

create table if not exists stream.edit_counts_1m
(
    wiki            LowCardinality(String),
    window_start    DateTime64(3, 'UTC'),                  -- 1분 창의 시작 (meta.dt 기준)
    edit_count      UInt64,
    emitted_at      DateTime64(3, 'UTC'),                  -- Kafka Streams가 결과를 낸 시각
    kafka_partition Int32,                                 -- 출력 토픽에서 읽은 위치. 같은 창의 사본을 구별한다
    kafka_offset    Int64,
    ingested_at     DateTime64(3, 'UTC') default now64(3)  -- ClickHouse에 들어온 시각
)
engine = MergeTree
partition by toDate(window_start)
order by (window_start, wiki);

-- 읽지 못한 메시지도 버리지 않고 남긴다. 조용히 사라지면 스트림과 배치가 왜 다른지 찾을 수 없다
create table if not exists stream.edit_counts_1m_errors
(
    raw_message     String,
    error           String,
    kafka_partition Int32,
    kafka_offset    Int64,
    ingested_at     DateTime64(3, 'UTC') default now64(3)
)
engine = MergeTree
order by ingested_at;

-- 출력 토픽 구독자. 메시지 하나가 JSON 한 줄이다. 시각은 epoch 밀리초 정수로 받아 view에서 바꾼다.
-- 이 모양은 stream/ 앱의 출력 계약(EditCountsTopology 주석)과 같아야 한다
create table if not exists stream.edit_counts_1m_queue
(
    wiki         String,
    window_start Int64,
    edit_count   UInt64,
    emitted_at   Int64
)
engine = Kafka
settings
    kafka_broker_list = 'kafka:19092',
    kafka_topic_list = 'wiki.edit_counts_1m',
    kafka_group_name = 'clickhouse-edit-counts',
    kafka_format = 'JSONEachRow',
    -- 기본값은 깨진 메시지에서 멈추고 계속 재시도한다. stream으로 두면 _error에 이유를 담아 넘긴다
    kafka_handle_error_mode = 'stream';

create materialized view if not exists stream.edit_counts_1m_mv to stream.edit_counts_1m as
select
    wiki,
    fromUnixTimestamp64Milli(window_start, 'UTC') as window_start,
    edit_count,
    fromUnixTimestamp64Milli(emitted_at, 'UTC')   as emitted_at,
    toInt32(_partition)                           as kafka_partition,
    toInt64(_offset)                              as kafka_offset
from stream.edit_counts_1m_queue
where length(_error) = 0;

create materialized view if not exists stream.edit_counts_1m_errors_mv to stream.edit_counts_1m_errors as
select
    _raw_message        as raw_message,
    _error              as error,
    toInt32(_partition) as kafka_partition,
    toInt64(_offset)    as kafka_offset
from stream.edit_counts_1m_queue
where length(_error) > 0;
