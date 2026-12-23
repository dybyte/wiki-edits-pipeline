package io.github.dybyte.wikiedits.stream;

import java.io.IOException;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * 원본 토픽의 값(JSON 문자열 바이트)을 {@link EditEvent}로 바꾼다.
 *
 * <p>JSON이 깨져 있으면 예외를 던지지 않고 null을 돌려준다. 예외를 던지면 기본 설정에서는 앱이 멈추고,
 * 다시 떠도 같은 메시지에서 또 멈춘다. null이 되면 시각 추출기가 음수 시각을 돌려주고,
 * Kafka Streams가 그 레코드를 건너뛰며 dropped-records 지표에 센다.
 */
public final class EditEventDeserializer implements Deserializer<EditEvent> {
    // ObjectReader는 여러 스레드가 같이 써도 된다
    private static final ObjectReader READER = new ObjectMapper().readerFor(EditEvent.class);

    @Override
    public EditEvent deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            return READER.readValue(data);
        } catch (IOException e) {
            return null;
        }
    }
}
