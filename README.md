# wiki-edits-pipeline

위키백과 실시간 편집 스트림(Wikimedia EventStreams)을 Kafka로 수집해 ClickHouse에 적재하고,
dbt로 시간별·위키별 편집 지표를 만드는 데이터 파이프라인이다. Airflow가 매시간 변환과 데이터 테스트를 실행하고,
Prometheus·Grafana로 Kafka 유입량과 컨슈머 lag을 관찰한다.

이 프로젝트의 질문은 하나다. **컨슈머가 죽거나 같은 날짜를 다시 계산해도 지표가 맞는가?**
컨슈머를 아무 때나 강제 종료하고, insert와 commit 사이에서 일부러 죽이고, 백필을 다시 돌리는 실험으로 확인했다.

| 2026-12-16 실험 | 결과 |
|---|---|
| 컨슈머 강제 종료(SIGKILL) 5회, 17,546건 | 유실 0, 중복 0 |
| 컨슈머 정상 종료(SIGTERM) 5회, 19,773건 | 유실 0, 중복 0 (이 실험으로 찾은 유실 버그를 고친 뒤) |
| insert 후 commit 전 강제 종료 4회 | raw 중복 442건 → staging 중복 0, 마트 대조 테스트 통과 |
| 같은 날짜 백필 재실행 | 재계산 전후 체크섬 동일 |
| 컨슈머 5분 정지 | lag 11,953건까지 쌓였다가 재시작 2초 만에 따라잡음 |

실험하다 실제 버그 두 개를 찾아 고쳤다. **정상 종료 때 받아 둔 메시지까지 커밋해 91건을 잃던 문제**(Kafka에서 되살림)와,
**적재가 계속되는 동안 마트와 데이터 테스트가 서로 다른 시점을 봐서 Airflow가 실패하던 문제**다. 자세한 내용은 아래 [장애 실험](#장애-실험)에 있다.

## 구조

```mermaid
flowchart LR
  ES["Wikimedia EventStreams<br/>(SSE, 초당 약 30건)"] --> P["producer<br/>SSE 위치 체크포인트"]
  P -->|"key = event_id"| K[("Kafka<br/>파티션 3개")]
  K --> C["consumer<br/>ClickHouse 적재 후 offset commit"]
  C --> R[("raw<br/>받은 그대로, 중복 포함")]
  R -->|dbt| S["staging<br/>JSON 펼치기, event_id 중복 제거"]
  S -->|dbt| M[("marts<br/>시간별·일별 편집 지표")]
  AF["Airflow<br/>매시간 dbt run → test"] -.-> M
  K -.-> X["kafka-exporter"] --> PR["Prometheus"] --> G["Grafana<br/>lag 대시보드"]
```

| 계층 | 테이블 | 한 행 = |
|---|---|---|
| raw | `raw.raw_recentchange` (MergeTree, 날짜 파티션) | 받은 이벤트 하나. JSON 원본, Kafka 파티션·오프셋, 적재 시각. 중복도 그대로 |
| staging | `staging.stg_recentchange` (view) | 이벤트 하나. canary 제외, `event_id`마다 가장 최근 적재 한 줄. 마지막 dbt run의 기준 시각(`stg_run_cutoff`)까지만 본다 |
| marts | `marts.fct_edits_hourly` (날짜 파티션 incremental), `marts.fct_edits_daily` | (시간, 위키) / (날짜, 위키)별 편집 수, 새 문서 수, 봇 비율, 바이트 증감, 편집자 수 |

## 실행

```bash
docker compose up -d --build
```

이 명령 하나로 수집(producer, consumer), Kafka, ClickHouse, Airflow, 모니터링 8개 서비스가 뜬다. 1분 뒤부터 raw에 데이터가 쌓인다.

- Grafana (Kafka 유입량, 컨슈머 lag): http://localhost:3000
- Airflow (매시간 dbt `run → test`): http://localhost:8080. 처음 관리자 비밀번호는 `docker compose logs airflow | grep -i password`
- ClickHouse 셸: `docker compose exec clickhouse clickhouse-client --user wiki --password wiki`

dbt나 실험 스크립트를 맥에서 직접 돌릴 때는 Python 환경을 만든다.

```bash
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt
cd dbt && ../.venv/bin/dbt run && ../.venv/bin/dbt test
```

## 설계 결정

| 결정 | 이유 | 반대로 했다면 |
|---|---|---|
| DW는 ClickHouse | 열 지향 DW이고, BigQuery·Snowflake·Redshift처럼 primary key가 유일성을 보장하지 않는다. 중복을 어디서 거를지 직접 설계해야 하는 실제 DW 조건이다 | PostgreSQL은 PK 제약이 중복을 대신 막아 실험의 의미가 사라진다. DuckDB는 한 번에 한 프로세스만 쓸 수 있어 컨슈머와 dbt가 동시에 쓸 수 없다 |
| 컨슈머는 ClickHouse insert가 끝난 뒤에만 offset commit, 자동 커밋 끔 | 둘 사이에서 죽으면 같은 batch를 다시 읽어 중복이 생기지만 유실은 없다 (at-least-once) | commit을 먼저 하면 그사이 장애가 유실이 된다. 자동 커밋은 1분 동안 모으는 사이에 DW에 없는 메시지까지 커밋한다 |
| raw는 중복을 받고 staging에서 `event_id`마다 한 줄만 남김 | raw는 수신 기록을 그대로 보존하고, 중복 흡수 규칙은 한 곳에만 둔다 | `ReplacingMergeTree`로 raw에서 합치면 병합 시점이 정해져 있지 않아 중복 수가 들쭉날쭉하다 |
| 컨슈머 flush는 2,000건 또는 1분 | ClickHouse는 insert마다 디스크 조각을 만든다. 크게 모아 넣되 raw 반영이 1분 넘게 늦지 않게 한다 | 한 건씩 넣으면 같은 데이터를 병합하느라 약 46배 다시 쓴다 (한 건씩 500번 insert 실험) |
| 프로듀서는 Kafka 전송 확인(flush) 뒤에만 SSE 위치를 5초마다 저장 | 죽으면 마지막 저장 이후 최대 5초치를 다시 보낼 뿐 빠지는 이벤트가 없다 | 먼저 저장하면 보내지 못한 이벤트를 보낸 것으로 기록해 유실된다 |
| 집계 기준은 이벤트 발생 시각(`meta.dt`, UTC) | 늦게 도착한 이벤트도 제 시간대에 들어간다 | 적재 시각 기준이면 컨슈머가 밀렸을 때 지표가 다른 시간대로 옮겨 간다 |
| hourly mart는 날짜 파티션 `insert_overwrite`, 평소 최근 이틀만 다시 계산 | 같은 날짜를 몇 번 다시 계산해도 그 파티션만 통째로 바뀌므로 결과가 같다 (멱등) | append 방식이면 다시 돌릴 때마다 같은 시간대 행이 쌓인다 |
| "편집"의 정의(`is_article_edit`)를 staging 한 곳에만 둠 | 위키백과 일반 문서의 `edit`·`new`만 센다. 전체 이벤트의 약 13%다 | 분류 변경(`categorize`)이 전체의 약 55%라, 그냥 세면 편집 수가 크게 부푼다 |

## 장애 실험

유실과 중복은 Kafka 오프셋으로 센다. raw에는 행마다 Kafka 파티션과 오프셋이 저장되므로, 실험 구간의 오프셋 범위와
raw를 파티션별로 맞춰 보면 빠진 것(유실)과 두 번 들어간 것(중복)이 정확히 나온다. 2026-12-16, 실제 스트림(초당 약 30~40건)을 받으며 실행했다.

| 실험 | 방법 | 결과 |
|---|---|---|
| 0. 컨슈머 정지 | 정상 5분 → 정지 5분 → 재시작, Prometheus·Kafka로 lag 측정 | 정상 lag은 커밋 주기 때문에 0~1,898 톱니. 정지 5분 뒤 11,953건, 재시작 2초 만에 2,000건씩 6번 넣어 따라잡음 |
| 1a. 무작위 강제 종료 | 20~90초 간격으로 SIGKILL 5회, 30초 뒤 재시작 | 17,546건 중 유실 0, 중복 0. batch를 모으는 중에 죽으면 DW에 들어간 적 없는 batch를 다시 읽을 뿐이다 |
| 1b. commit 전 강제 종료 | 환경 변수로 insert 직후 commit 전에 프로세스를 끝냄, 4회 | 실행마다 그 batch만큼 raw 중복(106·136·100·100건). staging 중복 0, dbt 테스트 13개 통과 |
| 1c. 정상 종료 | 1a와 같은 방식으로 SIGTERM 5회 | 19,773건 중 유실 0, 중복 0 (아래 버그 수정 후) |
| 2. 백필 재실행 | 같은 날짜 파티션을 다시 계산하고 체크섬 비교 | 10-22(53행), 12-16(186행) 모두 동일. 10-22는 한 달 전 기록과도 같다 |
| 3. 스키마 변경 | 모델이 모르는 중첩 필드가 섞인 이벤트 주입 | 중단 없이 기존 필드만 추출, 테스트 통과 |
| 중복 주입 | 최근 편집 1,000건을 raw에 한 번 더 넣음 | 마트 `edit_count` 12,125 그대로 |

### 실험으로 찾은 버그

**1. 정상 종료 때 메시지 유실 (91건).** 오늘 컨슈머를 정상 종료한 세 번에서 5·39·47건이 raw에 없었다.
종료 신호 처리기가 그 자리에서 예외를 던져, `consume()`이 막 돌려준 메시지를 batch에 넣기 전에 정리 코드가 돌았고,
`commit()`은 "받아 간 위치"까지 커밋했다. "적재 후 커밋" 원칙이 종료 경로에서만 깨져 있었다.
처리기는 표시만 남기고 루프 끝에서 넣고 커밋하도록 바꿨고(단위 테스트 추가), 빠진 메시지는 Kafka에 남아 있어
[`ingest/replay_gaps.py`](ingest/replay_gaps.py)로 오프셋 빈 구간만 다시 읽어 되살렸다. 수정 후 1c에서 유실 0을 확인했다.

**2. 적재 중 데이터 테스트 실패.** 컨슈머를 계속 돌리자 Airflow의 마트 대조 테스트가 실패했다. `dbt run` 3초 뒤
컨슈머가 2,002건을 넣었고, 뷰인 staging은 그것까지 보는데 마트는 3초 전 상태였다. 재시도는 더 낡은 마트로 다시 검사하므로 반드시 또 실패한다.
[`stg_run_cutoff`](dbt/models/staging/stg_run_cutoff.sql)가 실행마다 raw의 마지막 적재 시각을 고정하고, staging은 중복 제거 **전에**
그 시각까지만 읽게 했다. 나중에 걸면 기준 뒤에 들어온 중복 사본이 "가장 최근 적재"로 뽑혔다가 걸러져 이벤트가 빠진다.

실험별 예측과 사후 분석은 [experiments/README.md](experiments/README.md)에 있다.

## 데이터로 볼 수 있는 것

staging에 문서 제목(`page_title`), 사용자(`user_name`), 봇 여부, 바이트 증감이 있어 마트 외의 질문도 SQL로 바로 답할 수 있다.
편집 요약(`comment`)은 raw의 JSON 원본에 있다.

```sql
-- 편집자가 가장 많이 몰린 문서 (봇 제외)
select wiki, page_title, count() as edits, uniqExact(user_name) as editors
from staging.stg_recentchange
where is_article_edit and not is_bot
group by wiki, page_title
order by editors desc, edits desc
limit 10;
```

## 로컬 보안과 영속 데이터

Compose의 공개 포트는 모두 `127.0.0.1`에만 바인딩한다. 같은 Wi-Fi나 LAN의 다른 기기, 클라우드에서는 인터넷에서 접근할 수 없고,
클라우드 VM에서는 SSH 터널로 본다. Grafana는 로그인 없이 관리자 권한으로 들어가는 로컬 전용 설정이라 외부에 열지 않는다.
컨테이너끼리는 Docker 내부 네트워크의 서비스 이름(`clickhouse`, `kafka`)으로 통신한다.

데이터는 Docker named volume(`chdata`, `kafkadata`, `promdata`, `airflowdata`, `producercheckpoint`)에 남는다.
`docker compose stop`이나 컨테이너 재생성 뒤에도 유지되고 Git에는 포함되지 않는다. `docker compose down -v`는 volume까지 지운다.
Kafka 보관 기간은 `.env`의 `KAFKA_RETENTION_HOURS`로 바꿀 수 있다(기본 168시간).

## 테스트

```bash
.venv/bin/python -m unittest discover -s tests -v   # 적재 후 커밋 순서, 종료 신호 처리, 장애 주입, 체크포인트, 빈 구간 재적재 (8개)
cd dbt && ../.venv/bin/dbt test                      # 중복 제거, 마트 대조, 키 유일성 등 13개
```

## 디렉터리

```
wiki-edits-pipeline/
├── docker-compose.yml   # producer, consumer, Kafka, ClickHouse, Airflow, kafka-exporter, Prometheus, Grafana, stream(profile)
├── ingest/              # 프로듀서, 컨슈머, 둘이 쓰는 Dockerfile, 빈 오프셋 재적재, 학습용 샘플 적재
├── stream/              # 위키별 1분 편집 수를 세는 Kafka Streams 앱 (뼈대, 토폴로지 작성 중)
├── warehouse/init/      # raw, stream 테이블 DDL
├── dbt/                 # staging, marts, tests
├── airflow/             # 매시간 dbt run → test를 실행하는 Airflow
├── monitoring/          # Prometheus 수집 설정, Grafana 데이터 소스·대시보드
├── experiments/         # 장애·중복·백필·스키마 변경 재현 스크립트와 결과
└── tests/               # 수집 코드 단위 테스트
```

## 한계

- 브로커 1대, 복제본 1개인 단일 노드 구성이다. 브로커 장애 자체는 다루지 않는다.
- 하루 수백만 건 규모라 처리량 한계나 수평 확장은 검증하지 않았다.
- 수집은 Python 프로듀서·컨슈머다. Flink 같은 스트림 처리 엔진의 체크포인트 기반 exactly-once는 쓰지 않고, at-least-once와 읽을 때의 중복 제거로 정합성을 맞춘다.
- Airflow는 학습용 standalone(SQLite) 구성이다.
