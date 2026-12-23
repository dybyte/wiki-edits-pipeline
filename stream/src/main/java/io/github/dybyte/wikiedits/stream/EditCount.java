package io.github.dybyte.wikiedits.stream;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;

/**
 * 출력 토픽에 쓰는 결과 한 건: 한 위키의 1분 창 하나에 들어온 편집 수.
 *
 * <p>ClickHouse의 Kafka 엔진 테이블(warehouse/init/02_stream.sql)이 이 JSON을 읽는다.
 * 필드 이름이나 시각 형식을 바꾸면 그 SQL도 같이 바꾼다.
 *
 * @param wiki        위키 이름 (예: enwiki)
 * @param windowStart 창의 시작, UTC epoch 밀리초
 * @param editCount   그 창에 들어온 편집 수
 * @param emittedAt   이 결과를 낸 시각, UTC epoch 밀리초. 같은 창의 결과가 여러 번 나오면 가장 늦은 것이 최신이다
 */
@JsonPropertyOrder({"wiki", "window_start", "edit_count", "emitted_at"})
public record EditCount(
        @JsonProperty("wiki") String wiki,
        @JsonProperty("window_start") long windowStart,
        @JsonProperty("edit_count") long editCount,
        @JsonProperty("emitted_at") long emittedAt) {

    private static final ObjectWriter WRITER = new ObjectMapper().writerFor(EditCount.class);

    /** 출력 레코드의 키: "enwiki|1765962000000" (위키|창 시작). 같은 창의 결과는 키가 같다. */
    public String key() {
        return wiki + "|" + windowStart;
    }

    public String toJson() {
        try {
            return WRITER.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            // 문자열 하나와 숫자 셋이라 실패할 값이 없다
            throw new IllegalStateException("EditCount를 JSON으로 바꾸지 못했다: " + this, e);
        }
    }
}
