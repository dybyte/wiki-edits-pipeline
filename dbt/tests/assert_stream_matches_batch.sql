-- 실시간 경로와 배치 경로의 1분 편집 수가 다른 (분, 위키)를 찾는다. 최근 24시간만 본다.
--
-- 실패가 아니라 경고로 둔다. 배치 마트는 이 값과 무관하게 맞으므로 DAG를 멈출 이유가 없고,
-- 다를 수 있는 이유가 알려져 있다 (experiments/README.md의 S1~S4):
--   스트림이 적다: 앱이 멈췄다가 밀린 이벤트를 따라잡는 동안 순서가 섞여 grace를 넘긴 이벤트를 버렸다
--   스트림이 많다: 프로듀서가 강제 종료된 뒤 같은 이벤트를 토픽에 다시 보냈다 (배치는 event_id로 거르고 스트림은 거르지 않는다)
--   스트림이 0:    앱이 꺼져 있거나 결과가 아직 ClickHouse에 오지 않았다

{{ config(severity='warn') }}

select
    window_start,
    wiki,
    batch_edit_count,
    stream_edit_count,
    stream_copies
from {{ ref('rpt_stream_vs_batch') }}
where stream_edit_count != batch_edit_count
  and window_start >= (select max(window_start) from {{ ref('rpt_stream_vs_batch') }}) - interval 24 hour
