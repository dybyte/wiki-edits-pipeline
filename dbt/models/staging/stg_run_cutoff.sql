-- 이번 dbt run이 볼 데이터의 끝: 실행을 시작할 때 raw에 적재돼 있던 마지막 시각, 한 줄짜리 테이블.
--
-- 컨슈머는 dbt가 도는 동안에도 1분마다 계속 적재한다. staging이 이 시각까지만 보게 고정하지 않으면
-- dbt run이 만든 마트와 몇 초 뒤 dbt test가 다시 센 staging이 서로 다른 시점을 보게 되어
-- 대조 테스트(assert_*_matches_staging)가 데이터가 맞는데도 실패한다.
-- staging은 다음 dbt run 전까지 이 시각의 스냅샷으로 남는다.

{{ config(materialized='table') }}

select
    coalesce(max(ingested_at), toDateTime64('1970-01-01 00:00:00', 3, 'UTC')) as ingested_through
from {{ source('raw', 'raw_recentchange') }}
