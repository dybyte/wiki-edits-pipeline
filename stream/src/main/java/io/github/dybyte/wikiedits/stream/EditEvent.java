package io.github.dybyte.wikiedits.stream;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * recentchange 이벤트에서 집계에 필요한 필드만 담는다. JSON의 나머지 필드는 읽지 않고 버린다.
 *
 * <p>필드가 없으면 null이다. 원본에 없는 값을 0이나 빈 문자열로 채우지 않아야
 * "namespace가 0이다"와 "namespace가 없다"를 구별할 수 있다 (staging이 Nullable로 꺼내는 것과 같다).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record EditEvent(
        String wiki,
        String type,
        @JsonProperty("server_name") String serverName,
        Integer namespace,
        Meta meta) {

    /** 이벤트 봉투. id는 이벤트 고유 번호, dt는 이벤트가 만들어진 시각, domain은 보낸 곳이다. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Meta(String id, String dt, String domain) {
    }

    /** 시각을 읽을 수 없다는 표시. Kafka Streams는 음수 시각의 레코드를 처리하지 않고 버린다. */
    public static final long NO_TIMESTAMP = -1L;

    /**
     * "편집 수"에 넣을 이벤트인지. dbt staging의 is_article_edit과 같은 규칙이어야 배치와 숫자가 맞는다:
     * 위키백과의 일반 문서(namespace 0)를 고치거나(edit) 새로 만든(new) 것. canary는 뺀다.
     *
     * <p>canary는 Wikimedia가 스트림 점검용으로 흘려보내는 시험 이벤트다.
     * wiki가 없는 이벤트는 키로 쓸 값이 없어서 뺀다 (실제 편집 이벤트에는 항상 있다).
     */
    public boolean isArticleEdit() {
        boolean canary = meta != null && "canary".equals(meta.domain());
        return !canary
                && wiki != null
                && ("edit".equals(type) || "new".equals(type))
                && serverName != null && serverName.endsWith(".wikipedia.org")
                && namespace != null && namespace == 0;
    }

    /**
     * meta.dt를 UTC epoch 밀리초로 바꾼다. 배치의 event_ts와 같은 값이다.
     * 값이 없거나 형식이 틀리면 {@link #NO_TIMESTAMP}.
     */
    public long eventTimeMs() {
        if (meta == null || meta.dt() == null) {
            return NO_TIMESTAMP;
        }
        try {
            // 예: 2026-12-17T09:00:12.345Z
            return OffsetDateTime.parse(meta.dt()).toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            return NO_TIMESTAMP;
        }
    }
}
