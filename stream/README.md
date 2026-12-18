# stream: 위키별 1분 편집 수 (Kafka Streams)

`wiki.recentchange`를 읽어 위키별 1분 편집 수를 세고 `wiki.edit_counts_1m`에 쓰는 Java 앱이다.
ClickHouse가 그 토픽을 받아 `stream.edit_counts_1m`에 쌓고, dbt가 같은 (위키, 분)을 배치 결과와 비교한다.

## 지금 상태

뼈대만 있다. `EditCountsTopology.build()`가 아직 예외를 던지므로 앱은 시작하자마자 종료된다.
그래서 compose에서 `stream` profile로 묶어 `docker compose up`에는 포함하지 않는다.

## 직접 쓰는 것

| 위치 | 내용 |
| --- | --- |
| `src/main/java/io/github/dybyte/wikiedits/stream/EditCountsTopology.java` | 토폴로지 |
| 같은 패키지에 새 클래스 | 시각 추출기, 결과 JSON 레코드 |
| `src/test/java/io/github/dybyte/wikiedits/stream/` | TopologyTestDriver 테스트 |

## 이미 있는 것

| 위치 | 하는 일 |
| --- | --- |
| `build.gradle.kts` | Java 21, kafka-streams 4.4.0, Jackson, 로그, 테스트 도구(kafka-streams-test-utils, JUnit 5) |
| `App.java` | 환경 변수로 설정을 만들고 앱을 시작·종료한다. 처리 중 예외가 나면 종료 코드 1로 끝난다 |
| `Dockerfile` | JDK로 빌드하고 JRE 이미지에 담는다. root가 아닌 사용자로 실행한다 |
| `../docker-compose.yml`의 `kafka-init`, `stream` | 출력 토픽 생성(파티션 1개), 앱 실행 |
| `../warehouse/init/02_stream.sql` | Kafka 엔진 테이블 → materialized view → MergeTree. 읽지 못한 메시지는 `stream.edit_counts_1m_errors`에 남긴다 |

## 출력 계약

ClickHouse의 Kafka 엔진 테이블이 이 모양을 읽는다. 필드 이름이나 시각 형식을 바꾸면 `02_stream.sql`도 같이 바꾼다.

```
토픽  wiki.edit_counts_1m
키    "enwiki|1765962000000"   (문자열, 위키|창 시작)
값    {"wiki":"enwiki","window_start":1765962000000,"edit_count":12,"emitted_at":1765962091234}
      window_start, emitted_at은 UTC epoch 밀리초 정수
```

## 설정

앱은 환경 변수만 읽는다. 실험에서 바꾸는 값은 compose에서 `STREAM_`으로 시작하는 이름으로 넘긴다.

| 앱 변수 | compose에서 바꿀 때 | 기본값 | 쓰는 실험 |
| --- | --- | --- | --- |
| `WINDOW_GRACE_SEC` | `STREAM_GRACE_SEC` | 30 | S3 |
| `PROCESSING_GUARANTEE` | `STREAM_PROCESSING_GUARANTEE` | `exactly_once_v2` | S2 |
| `STATESTORE_CACHE_MAX_BYTES` | `STREAM_CACHE_MAX_BYTES` | Kafka Streams 기본값 | S2 |
| `AUTO_OFFSET_RESET` | `STREAM_AUTO_OFFSET_RESET` | `latest` | 처음 시작할 때만 |
| `KAFKA_BOOTSTRAP`, `INPUT_TOPIC`, `OUTPUT_TOPIC`, `APPLICATION_ID`, `STATE_DIR` | 없음 | compose가 정한 값 | |

`AUTO_OFFSET_RESET`은 이 `application.id`로 커밋한 오프셋이 없을 때만 쓰인다.
`latest`라서 앱을 켠 뒤의 이벤트만 센다. 켠 직후의 첫 분은 일부만 세므로 비교에서 뺀다.
`earliest`로 두면 토픽에 남은 며칠치를 한꺼번에 따라잡는다. 이건 S3과 같은 상황이라 S0 결과에 섞인다.

## 명령

테스트와 빌드는 맥에서 돌린다. Gradle이 설치된 JDK 21을 찾아 쓴다.

```bash
cd stream && ./gradlew test
```

```bash
cd stream && ./gradlew build
```

앱 켜기, 로그 보기, 끄기 (저장소 루트에서):

```bash
docker compose --profile stream up -d --build stream
```

```bash
docker compose logs -f stream
```

```bash
docker compose stop stream
```

실험에서 설정을 바꿔 다시 띄우는 예 (grace 0초):

```bash
STREAM_GRACE_SEC=0 docker compose --profile stream up -d stream
```

ClickHouse volume에 이미 데이터가 있으면 `02_stream.sql`이 자동으로 실행되지 않는다. 한 번 직접 실행한다. 다시 실행해도 안전하다:

```bash
docker compose exec -T clickhouse clickhouse-client --user wiki --password wiki --multiquery < warehouse/init/02_stream.sql
```

## 확인한 것 (2026-12-17)

- Gradle 빌드, Docker 이미지 빌드, 컨테이너 실행. 지금은 `build()`의 예외로 종료하는 것까지 확인했다.
- ClickHouse Kafka 엔진은 **커밋된 트랜잭션의 메시지만 읽는다** (`read_committed`).
  임시 토픽에 트랜잭션 커밋 2건, 중단 1건, 깨진 메시지 1건을 넣었다.
  커밋된 2건은 `edit_counts_1m`에, 깨진 1건은 `edit_counts_1m_errors`에 들어갔고, 중단된 1건은 들어가지 않았다.
- 테이블을 만들기 전에 토픽에 넣은 메시지도 읽었다. 새 컨슈머 그룹은 토픽 처음부터 읽는다.
