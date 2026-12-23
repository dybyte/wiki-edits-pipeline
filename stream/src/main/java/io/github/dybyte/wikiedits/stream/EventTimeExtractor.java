package io.github.dybyte.wikiedits.stream;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * 레코드의 시각을 Kafka가 붙인 시각이 아니라 이벤트 안의 meta.dt로 정한다.
 *
 * <p>Kafka Streams는 이 시각으로 레코드가 어느 1분 창에 들어갈지, 창을 언제 닫을지를 정한다.
 * Kafka 레코드 시각(프로듀서가 보낸 시각)을 쓰면, 프로듀서가 멈췄다가 밀린 이벤트를 몰아 보낼 때
 * 전부 "지금" 창에 들어가 배치 결과와 달라진다. 배치는 meta.dt(event_ts)로 분을 나누기 때문이다.
 *
 * <p>시각을 읽지 못하면 음수를 돌려준다. 그 레코드는 처리되지 않고 dropped-records 지표에 잡힌다.
 */
public final class EventTimeExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof EditEvent event) {
            return event.eventTimeMs();
        }
        return EditEvent.NO_TIMESTAMP;
    }
}
