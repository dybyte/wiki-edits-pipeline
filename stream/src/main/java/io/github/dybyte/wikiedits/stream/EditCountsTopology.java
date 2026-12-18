package io.github.dybyte.wikiedits.stream;

import java.time.Duration;

import org.apache.kafka.streams.Topology;

/**
 * 위키별 1분 편집 수 토폴로지. 직접 구현하는 부분이다.
 *
 * <p>시각 추출기와 JSON 레코드 클래스도 이 패키지에 직접 만든다.
 *
 * <p>출력 계약. ClickHouse 테이블(warehouse/init/02_stream.sql)이 이 모양을 읽는다.
 * <pre>
 * 토픽  wiki.edit_counts_1m
 * 키    "enwiki|1765962000000"  (문자열, 위키|창 시작)
 * 값    {"wiki":"enwiki","window_start":1765962000000,"edit_count":12,"emitted_at":1765962091234}
 *       window_start, emitted_at은 UTC epoch 밀리초 정수
 * </pre>
 * 필드 이름이나 시각 형식을 바꾸면 02_stream.sql의 Kafka 엔진 테이블과 materialized view도 같이 바꾼다.
 */
public final class EditCountsTopology {

    private EditCountsTopology() {
    }

    /**
     * @param inputTopic  원본 편집 이벤트 토픽 (키 event_id, 값 JSON)
     * @param outputTopic 창별 결과 토픽
     * @param grace       창이 끝난 뒤에도 늦은 이벤트를 받아 주는 시간
     */
    public static Topology build(String inputTopic, String outputTopic, Duration grace) {
        throw new UnsupportedOperationException(
                "EditCountsTopology.build()가 아직 구현되지 않았다");
    }
}
