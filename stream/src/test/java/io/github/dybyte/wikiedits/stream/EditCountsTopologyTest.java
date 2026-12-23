package io.github.dybyte.wikiedits.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.AutoOffsetReset;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 브로커 없이 토폴로지를 돌려, 레코드 시각(meta.dt)만으로 창과 grace가 어떻게 움직이는지 확인한다.
 *
 * <p>읽기 전에 알아 둘 것
 * <ul>
 *   <li>창을 닫는 것은 벽시계가 아니라 "스트림 시각"이다. 스트림 시각은 지금까지 본 레코드 시각의 최댓값이라,
 *       뒤 시각의 레코드가 하나 들어와야 앞의 창이 닫힌다. 테스트에서는 {@link #advanceStreamTimeTo}가 그 레코드를 보낸다.</li>
 *   <li>테스트 드라이버는 토픽마다 파티션이 하나라 스트림 시각도 하나다. 실제로는 리파티션 토픽의 파티션마다 따로 흐른다.</li>
 *   <li>닫힌 창의 결과는 레코드를 처리할 때 벽시계로 1초에 한 번까지만 모아서 나간다 (Kafka Streams 내부 간격).
 *       테스트 드라이버의 벽시계는 멈춰 있어서 {@link #send}가 레코드마다 1초씩 밀어 준다.
 *       밀린 이벤트를 한꺼번에 처리하는 상황은 {@link #sendWithoutAdvancingWallClock}으로 만든다.</li>
 * </ul>
 */
class EditCountsTopologyTest {
    private static final String INPUT = "wiki.recentchange";
    private static final String OUTPUT = "wiki.edit_counts_1m";
    private static final Duration GRACE = Duration.ofSeconds(30);
    /** 테스트에서 고정한 "결과를 낸 시각" */
    private static final long EMITTED_AT = 1_765_962_091_234L;
    /** 09:00 창의 시작. 이 창은 09:01:00에 끝나고, grace 30초를 더한 09:01:30에 닫힌다 */
    private static final Instant T0900 = Instant.parse("2026-12-17T09:00:00Z");
    private static final Instant T0901 = Instant.parse("2026-12-17T09:01:00Z");
    /** 스트림 시각만 밀기 위해 보내는 편집의 위키. 검증 대상과 섞이지 않게 따로 둔다 */
    private static final String TICK_WIKI = "tickwiki";

    /** Kafka Streams 내부 설정 이름 (StreamsConfig.InternalConfig.EMIT_INTERVAL_MS_KSTREAMS_WINDOWED_AGGREGATION) */
    private static final String EMIT_INTERVAL_CONFIG = "__emit.interval.ms.kstreams.windowed.aggregation__";

    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path stateDir;

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> input;
    private TestOutputTopic<String, String> output;
    private int nextEventNumber = 1;

    @BeforeEach
    void setUp() {
        startDriver("edit-counts-test", Map.of());
    }

    private void startDriver(String applicationId, Map<String, Object> overrides) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        // 닫힌 창을 내보내는 간격. 운영 기본값은 벽시계 1초인데 테스트 드라이버는 따로 주지 않으면 0으로 바꾼다.
        // 운영과 같게 되돌려야 "밀린 것을 따라잡는 동안에는 내보내지 못한다"를 테스트에서도 볼 수 있다
        props.put(EMIT_INTERVAL_CONFIG, 1000L);
        props.putAll(overrides);

        driver = new TopologyTestDriver(
                EditCountsTopology.build(INPUT, OUTPUT, GRACE, AutoOffsetReset.latest(), () -> EMITTED_AT), props);
        input = driver.createInputTopic(INPUT, new StringSerializer(), new StringSerializer());
        output = driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void countsEditsPerWikiInEachOneMinuteWindow() {
        sendEdit("enwiki", "2026-12-17T09:00:10Z");
        sendEdit("kowiki", "2026-12-17T09:00:30Z");
        sendEdit("enwiki", "2026-12-17T09:00:50Z");
        sendEdit("enwiki", "2026-12-17T09:01:05Z");   // 다음 창

        advanceStreamTimeTo("2026-12-17T09:02:30Z");   // 09:00 창과 09:01 창이 모두 닫힌다

        Map<String, Long> counts = readCounts();
        assertEquals(2L, counts.get(key("enwiki", T0900)));
        assertEquals(1L, counts.get(key("kowiki", T0900)));
        assertEquals(1L, counts.get(key("enwiki", T0901)));
        assertEquals(3, counts.size(), "다른 창은 아직 닫히지 않았다: " + counts);
    }

    @Test
    void windowStartsExactlyOnTheMinute() {
        sendEdit("enwiki", "2026-12-17T09:00:00.000Z");   // 09:00 창의 첫 순간
        sendEdit("enwiki", "2026-12-17T09:00:59.999Z");   // 09:00 창의 마지막 순간
        sendEdit("enwiki", "2026-12-17T09:01:00.000Z");   // 09:01 창의 첫 순간

        advanceStreamTimeTo("2026-12-17T09:02:30Z");

        Map<String, Long> counts = readCounts();
        assertEquals(2L, counts.get(key("enwiki", T0900)));
        assertEquals(1L, counts.get(key("enwiki", T0901)));
    }

    @Test
    void lateEventWithinGraceIsCounted() {
        sendEdit("enwiki", "2026-12-17T09:00:10Z");
        advanceStreamTimeTo("2026-12-17T09:01:29.999Z");   // 창이 닫히기 1밀리초 전

        sendEdit("enwiki", "2026-12-17T09:00:55Z");        // 약 35초 늦게 왔지만 창은 아직 열려 있다

        advanceStreamTimeTo("2026-12-17T09:01:30Z");
        assertEquals(2L, readCounts().get(key("enwiki", T0900)));
        assertEquals(0.0, droppedRecords());
    }

    @Test
    void lateEventAfterGraceIsDropped() {
        sendEdit("enwiki", "2026-12-17T09:00:10Z");
        advanceStreamTimeTo("2026-12-17T09:01:30Z");       // 창의 끝(09:01:00) + grace(30초) = 닫힘

        sendEdit("enwiki", "2026-12-17T09:00:55Z");        // 닫힌 창에 속한 이벤트는 버려진다

        advanceStreamTimeTo("2026-12-17T09:03:00Z");
        List<KeyValue<String, EditCountJson>> results = readResults();
        List<KeyValue<String, EditCountJson>> window0900 = results.stream()
                .filter(r -> r.key.equals(key("enwiki", T0900)))
                .toList();
        assertEquals(1, window0900.size(), "닫힌 창의 결과가 다시 나오면 안 된다");
        assertEquals(1L, window0900.get(0).value.editCount());
        // 운영에서 "늦어서 버린 건수"를 보는 지표. 실험 S3에서 이 값을 읽는다
        assertEquals(1.0, droppedRecords());
    }

    @Test
    void onlyWikipediaArticleEditsAreCounted() {
        Instant at = Instant.parse("2026-12-17T09:00:10Z");
        // 세는 것: 위키백과 일반 문서(namespace 0)의 편집과 새 문서
        send(event("enwiki", "edit", "en.wikipedia.org", 0, "en.wikipedia.org", at));
        send(event("enwiki", "new", "en.wikipedia.org", 0, "en.wikipedia.org", at));
        // 세지 않는 것
        send(event("enwiki", "log", "en.wikipedia.org", 0, "en.wikipedia.org", at));           // 편집이 아닌 유형
        send(event("enwiki", "categorize", "en.wikipedia.org", 0, "en.wikipedia.org", at));
        send(event("enwiki", "edit", "en.wikipedia.org", 1, "en.wikipedia.org", at));          // 토론 문서
        send(event("wikidatawiki", "edit", "www.wikidata.org", 0, "www.wikidata.org", at));    // 위키백과가 아님
        send(event("commonswiki", "edit", "commons.wikimedia.org", 0, "commons.wikimedia.org", at));
        send(event("enwiki", "edit", "en.wikipedia.org", 0, "canary", at));                    // 점검용 시험 이벤트
        send(event("enwiki", "edit", "en.wikipedia.org", null, "en.wikipedia.org", at));       // namespace 없음
        send(event("enwiki", "edit", null, 0, "en.wikipedia.org", at));                        // server_name 없음
        send(event(null, "edit", "en.wikipedia.org", 0, "en.wikipedia.org", at));              // wiki 없음
        send(event("enwiki", "edit", "en.wikipedia.org", 0, "en.wikipedia.org", null));        // 시각 없음
        send("{깨진 JSON");
        send(null);

        advanceStreamTimeTo("2026-12-17T09:01:30Z");

        Map<String, Long> counts = readCounts();
        assertEquals(Map.of(key("enwiki", T0900), 2L), counts);
        // 시각을 읽지 못한 세 건(시각 없음, 깨진 JSON, 빈 값)은 처리되지 않고 지표에 잡힌다
        assertEquals(3.0, droppedRecords());
    }

    @Test
    void resultIsWrittenOnceAndOnlyAfterTheWindowCloses() {
        sendEdit("enwiki", "2026-12-17T09:00:10Z");
        sendEdit("enwiki", "2026-12-17T09:00:20Z");
        assertTrue(output.isEmpty(), "창이 열려 있는 동안에는 중간 값을 내지 않는다");

        advanceStreamTimeTo("2026-12-17T09:01:29.999Z");
        assertTrue(output.isEmpty(), "창의 끝은 지났지만 grace가 남았다");

        advanceStreamTimeTo("2026-12-17T09:01:30Z");
        List<KeyValue<String, String>> written = output.readKeyValuesToList();
        assertEquals(1, written.size());
        assertEquals("enwiki|" + T0900.toEpochMilli(), written.get(0).key);
        assertEquals(
                "{\"wiki\":\"enwiki\",\"window_start\":" + T0900.toEpochMilli()
                        + ",\"edit_count\":2,\"emitted_at\":" + EMITTED_AT + "}",
                written.get(0).value);

        advanceStreamTimeTo("2026-12-17T09:05:00Z");
        assertTrue(readResults().stream().noneMatch(r -> r.key.equals(key("enwiki", T0900))),
                "같은 창의 결과는 한 번만 나간다");
    }

    @Test
    void sameEventSentTwiceIsCountedTwice() {
        // 프로듀서가 강제 종료된 뒤 같은 이벤트를 다시 보내면 원본 토픽에 두 번 들어간다.
        // 지금 토폴로지는 중복을 거르지 않으므로 두 번 센다 (배치는 staging에서 event_id로 거른다). 실험 S4가 이 차이를 잰다
        String duplicated = event("enwiki", "edit", "en.wikipedia.org", 0, "en.wikipedia.org",
                Instant.parse("2026-12-17T09:00:10Z"));
        String eventId = eventId(duplicated);
        input.pipeInput(eventId, duplicated);
        input.pipeInput(eventId, duplicated);

        advanceStreamTimeTo("2026-12-17T09:01:30Z");
        assertEquals(2L, readCounts().get(key("enwiki", T0900)));
    }

    @Test
    void closedWindowsAreAllWrittenWhenCatchingUpABacklog() {
        // 앱이 다시 뜬 직후에는 그전에 쓴 창이 디스크의 저장소에만 있고 메모리 캐시에는 없다.
        // 캐시를 꺼서 "창이 저장소에만 있는" 같은 상황을 만든다
        driver.close();
        startDriver("edit-counts-test-no-cache", Map.of(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L));

        // 밀린 몇 분치는 벽시계로는 한순간에 처리된다. 여기서는 벽시계를 세워 둔 채 10분치를 보낸다.
        // 닫힌 창을 내보내는 일은 벽시계 1초에 한 번뿐이라, 이 10분 동안은 한 번도 내보내지 못한다
        for (int minute = 0; minute < 10; minute++) {
            for (int second = 5; second < 60; second += 10) {   // 분마다 6건
                sendWithoutAdvancingWallClock("enwiki", T0900.plusSeconds(minute * 60L + second));
            }
        }

        assertTrue(output.isEmpty(), "벽시계가 멈춰 있는 동안에는 닫힌 창도 나가지 않는다");

        // 따라잡은 뒤 1초가 지나고 다음 이벤트가 온다. 09:00~09:09 창 10개가 모두 닫혀 있다
        advanceStreamTimeTo("2026-12-17T09:10:30Z");

        Map<String, Long> counts = readCounts();
        for (int minute = 0; minute < 10; minute++) {
            Instant windowStart = T0900.plusSeconds(minute * 60L);
            assertEquals(6L, counts.get(key("enwiki", windowStart)), windowStart + " 창의 결과가 없다: " + counts);
        }
        assertEquals(0.0, droppedRecords());
    }

    // ---------- 도우미 ----------

    /** 위키백과 일반 문서 편집 한 건을 주어진 시각(meta.dt)으로 보낸다. */
    private void sendEdit(String wiki, String isoTime) {
        String host = wiki.replace("wiki", "") + ".wikipedia.org";
        send(event(wiki, "edit", host, 0, host, Instant.parse(isoTime)));
    }

    /** 스트림 시각을 이 시각까지 민다. 검증 대상이 아닌 위키의 편집을 하나 보내는 방식이다. */
    private void advanceStreamTimeTo(String isoTime) {
        send(event(TICK_WIKI, "edit", "tick.wikipedia.org", 0, "tick.wikipedia.org", Instant.parse(isoTime)));
    }

    private void send(String json) {
        driver.advanceWallClockTime(Duration.ofSeconds(1));
        input.pipeInput(json == null ? null : eventId(json), json);
    }

    /** 벽시계를 밀지 않고 편집 한 건을 보낸다. 밀린 이벤트를 한꺼번에 처리하는 상황을 만든다. */
    private void sendWithoutAdvancingWallClock(String wiki, Instant at) {
        String host = wiki.replace("wiki", "") + ".wikipedia.org";
        String json = event(wiki, "edit", host, 0, host, at);
        input.pipeInput(eventId(json), json);
    }

    /** 실제 이벤트와 같은 모양의 JSON을 만든다. null을 준 필드는 넣지 않는다. */
    private String event(String wiki, String type, String serverName, Integer namespace, String domain, Instant dt) {
        ObjectNode event = JSON.createObjectNode();
        ObjectNode meta = event.putObject("meta");
        meta.put("id", "event-" + nextEventNumber++);
        if (dt != null) {
            meta.put("dt", dt.toString());
        }
        if (domain != null) {
            meta.put("domain", domain);
        }
        meta.put("stream", "mediawiki.recentchange");   // 토폴로지가 읽지 않는 필드
        if (wiki != null) {
            event.put("wiki", wiki);
        }
        if (type != null) {
            event.put("type", type);
        }
        if (serverName != null) {
            event.put("server_name", serverName);
        }
        if (namespace != null) {
            event.put("namespace", namespace);
        }
        event.put("title", "Some page");
        event.put("user", "Someone");
        return event.toString();
    }

    private static String eventId(String json) {
        try {
            return JSON.readTree(json).path("meta").path("id").asText(null);
        } catch (Exception e) {
            return null;   // 깨진 JSON을 보낼 때는 키도 없다
        }
    }

    private static String key(String wiki, Instant windowStart) {
        return wiki + "|" + windowStart.toEpochMilli();
    }

    /** 출력 토픽 값의 모양. 테스트에서 JSON을 다시 읽을 때만 쓴다 */
    private record EditCountJson(String wiki, long windowStart, long editCount, long emittedAt) {
    }

    /** 지금까지 나온 결과를 읽는다. 스트림 시각을 밀려고 보낸 위키는 뺀다. */
    private List<KeyValue<String, EditCountJson>> readResults() {
        List<KeyValue<String, EditCountJson>> results = new ArrayList<>();
        for (KeyValue<String, String> record : output.readKeyValuesToList()) {
            try {
                var node = JSON.readTree(record.value);
                EditCountJson value = new EditCountJson(
                        node.get("wiki").asText(), node.get("window_start").asLong(),
                        node.get("edit_count").asLong(), node.get("emitted_at").asLong());
                if (!value.wiki().equals(TICK_WIKI)) {
                    results.add(KeyValue.pair(record.key, value));
                }
            } catch (Exception e) {
                throw new AssertionError("출력 값이 JSON이 아니다: " + record.value, e);
            }
        }
        return results;
    }

    /** 키("위키|창 시작")별 편집 수. 같은 키가 두 번 나오면 실패한다. */
    private Map<String, Long> readCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (KeyValue<String, EditCountJson> result : readResults()) {
            Long previous = counts.put(result.key, result.value.editCount());
            assertEquals(null, previous, "같은 창의 결과가 두 번 나왔다: " + result.key);
        }
        return counts;
    }

    /** 처리하지 않고 버린 레코드 수 (늦게 왔거나 시각을 읽지 못한 것). */
    private double droppedRecords() {
        return driver.metrics().entrySet().stream()
                .filter(e -> e.getKey().name().equals("dropped-records-total"))
                .mapToDouble(e -> ((Number) e.getValue().metricValue()).doubleValue())
                .sum();
    }
}
