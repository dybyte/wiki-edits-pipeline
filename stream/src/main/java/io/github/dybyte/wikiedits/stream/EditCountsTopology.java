package io.github.dybyte.wikiedits.stream;

import java.time.Duration;
import java.util.function.LongSupplier;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.AutoOffsetReset;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.EmitStrategy;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;

/**
 * 위키별 1분 편집 수 토폴로지.
 *
 * <pre>
 * wiki.recentchange (키 event_id, 값 JSON, 파티션 3개)
 *   1. 값을 EditEvent로 읽고, 레코드 시각을 meta.dt로 정한다
 *   2. 위키백과 일반 문서 편집만 남긴다 (staging의 is_article_edit과 같은 규칙)
 *   3. 키를 wiki로 바꾼다  → 리파티션 토픽을 거쳐 같은 위키가 한 파티션에 모인다
 *   4. 1분 창으로 나눠 센다. 창이 끝나고 grace가 지나면 결과를 한 번만 낸다
 *   5. JSON으로 바꿔 wiki.edit_counts_1m에 쓴다
 * </pre>
 *
 * <p>출력 계약. ClickHouse 테이블(warehouse/init/02_stream.sql)이 이 모양을 읽는다.
 * <pre>
 * 토픽  wiki.edit_counts_1m
 * 키    "enwiki|1765962000000"  (문자열, 위키|창 시작)
 * 값    {"wiki":"enwiki","window_start":1765962000000,"edit_count":12,"emitted_at":1765962091234}
 *       window_start, emitted_at은 UTC epoch 밀리초 정수
 * </pre>
 * 필드 이름이나 시각 형식을 바꾸면 02_stream.sql의 Kafka 엔진 테이블과 materialized view도 같이 바꾼다.
 *
 * <p>같은 이벤트가 원본 토픽에 두 번 들어 있으면 두 번 센다. 중복 제거는 하지 않는다 (실험 S4).
 */
public final class EditCountsTopology {
    /** 창 크기. 배치 비교 모델이 toStartOfMinute으로 맞춰 보므로 1분에서 바꾸면 그 모델도 바꾼다. */
    public static final Duration WINDOW_SIZE = Duration.ofMinutes(1);
    /** 창별 개수를 담는 상태 저장소 이름. 변경 로그 토픽 이름(application.id-이 이름-changelog)에도 들어간다. */
    public static final String STORE_NAME = "edit-counts-1m";
    /**
     * 창 저장소가 창을 보관하는 기간. 기본값(창 크기 + grace = 90초)으로 두면 닫힌 창이 결과를 내기 전에 사라질 수 있다.
     *
     * <p>닫힌 창의 결과는 레코드를 처리할 때 벽시계 1초에 한 번만 모아서 내보내는데, 저장소는
     * "지금까지 쓴 창 시작 시각의 최댓값 - 보관 기간"보다 앞선 창을 조회해 주지 않는다. 기본값이면 창 s는 스트림 시각이
     * s+90초 ~ s+120초인 동안에만 조회된다. 실시간에서는 30초라 충분하지만, 앱이 다시 떠서 밀린 이벤트를 따라잡을 때는
     * 이 구간을 1초도 안 돼 지나가므로 재시작 전에 쓴 창이 경고도 지표도 없이 빠진다 (2026-12-19 강제 종료 실험에서
     * 한 분의 창 41개가 통째로 빠져서 찾았다).
     *
     * <p>보관 기간은 내보내기 한 번과 다음 번 사이에 스트림 시각이 건너뛰는 폭보다 길면 된다. 초당 2만 건을 따라잡아도
     * 1초에 약 11분치이므로 하루는 그 100배가 넘는다. 하루치를 들고 있어도 (위키 약 40개 × 1,440분) 6만 행 정도다.
     */
    public static final Duration STORE_RETENTION = Duration.ofDays(1);

    // 원본 토픽은 읽기만 한다. 쓰는 쪽은 필요 없어서 만들지 않았다
    private static final Serde<EditEvent> EDIT_EVENT_SERDE = Serdes.serdeFrom(
            (topic, event) -> {
                throw new UnsupportedOperationException("EditEvent는 읽기 전용이다");
            },
            new EditEventDeserializer());

    private EditCountsTopology() {
    }

    /**
     * @param inputTopic  원본 편집 이벤트 토픽 (키 event_id, 값 JSON)
     * @param outputTopic 창별 결과 토픽
     * @param grace       창이 끝난 뒤에도 늦은 이벤트를 받아 주는 시간
     * @param inputStart  커밋한 오프셋이 없을 때(이 application.id로 처음 시작할 때) 원본 토픽을 어디부터 읽을지
     */
    public static Topology build(String inputTopic, String outputTopic, Duration grace, AutoOffsetReset inputStart) {
        return build(inputTopic, outputTopic, grace, inputStart, System::currentTimeMillis);
    }

    /** 테스트에서 emitted_at을 고정할 수 있게 시계를 받는다. */
    static Topology build(String inputTopic, String outputTopic, Duration grace, AutoOffsetReset inputStart,
                          LongSupplier clock) {
        StreamsBuilder builder = new StreamsBuilder();

        builder.stream(inputTopic, Consumed.with(Serdes.String(), EDIT_EVENT_SERDE)
                        // 이 원본 토픽에만 건다. 리파티션 토픽은 Kafka Streams가 앞 단계의 레코드 시각을 그대로 실어 보낸다
                        .withTimestampExtractor(new EventTimeExtractor())
                        // 시작 위치도 원본 토픽에만 건다. 컨슈머 설정(auto.offset.reset)으로 주면 리파티션 토픽에도 적용돼서,
                        // 리파티션 토픽에 커밋한 오프셋이 생기기 전에 앱이 다시 뜨면 앞 단계가 써 둔 레코드를 건너뛸 수 있다.
                        // 리파티션 토픽은 Kafka Streams 기본값(earliest)대로 항상 처음부터 읽는다
                        .withOffsetResetPolicy(inputStart)
                        .withName("read-recentchange"))
                .filter((eventId, event) -> event != null && event.isArticleEdit(),
                        Named.as("keep-article-edits"))
                // 값은 세는 데 쓰지 않는다. 리파티션 토픽을 들여다볼 때 어떤 이벤트인지 알 수 있게 event_id를 싣는다
                .map((eventId, event) -> KeyValue.pair(event.wiki(), eventId == null ? "" : eventId),
                        Named.as("key-by-wiki"))
                // 키가 바뀌었으므로 여기서 리파티션 토픽(application.id-by-wiki-repartition)이 생긴다
                .groupByKey(Grouped.with("by-wiki", Serdes.String(), Serdes.String()))
                // 창은 [분 시작, 다음 분 시작). 스트림 시각이 창의 끝 + grace를 지나면 창이 닫히고, 그 뒤에 온 레코드는 버린다
                .windowedBy(TimeWindows.ofSizeAndGrace(WINDOW_SIZE, grace))
                // 창이 닫힐 때 최종 값만 한 번 낸다. 기본값(onWindowUpdate)은 같은 창의 중간 값을 여러 번 낸다
                .emitStrategy(EmitStrategy.onWindowClose())
                .count(Named.as("count-per-window"),
                        Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(STORE_NAME)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                                .withRetention(STORE_RETENTION))
                .toStream(Named.as("closed-windows"))
                .map((windowedWiki, count) -> {
                    EditCount result = new EditCount(
                            windowedWiki.key(), windowedWiki.window().start(), count, clock.getAsLong());
                    return KeyValue.pair(result.key(), result.toJson());
                }, Named.as("to-json"))
                .to(outputTopic, Produced.with(Serdes.String(), Serdes.String()).withName("write-edit-counts"));

        return builder.build();
    }
}
