package io.github.dybyte.wikiedits.stream;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.streams.AutoOffsetReset;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 실행 진입점. 환경 변수로 설정을 만들고, 토폴로지를 띄우고, 종료 신호를 받으면 닫는다.
 * 무엇을 어떻게 셀지는 {@link EditCountsTopology}가 정한다.
 *
 * <p>설정은 모두 환경 변수로 받는다 (stream/README.md의 표).
 */
public final class App {
    private static final Logger log = LoggerFactory.getLogger(App.class);
    /** 원본과 리파티션 토픽을 읽는 컨슈머에만 적용한다. 상태를 복구하는 컨슈머는 기본값(1MB)으로 빨리 읽는다 */
    private static final String FETCH_BYTES_CONFIG =
            StreamsConfig.mainConsumerPrefix(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG);

    private App() {
    }

    public static void main(String[] args) throws InterruptedException {
        String inputTopic = env("INPUT_TOPIC", "wiki.recentchange");
        String outputTopic = env("OUTPUT_TOPIC", "wiki.edit_counts_1m");
        Duration grace = Duration.ofSeconds(Long.parseLong(env("WINDOW_GRACE_SEC", "30")));
        // 이 application.id로 처음 시작할 때 원본 토픽 어디부터 읽을지.
        // latest = 지금부터. earliest로 두면 토픽에 남은 며칠치를 처음부터 한꺼번에 따라잡는다
        String inputStartName = env("AUTO_OFFSET_RESET", "latest");
        AutoOffsetReset inputStart = switch (inputStartName) {
            case "latest" -> AutoOffsetReset.latest();
            case "earliest" -> AutoOffsetReset.earliest();
            default -> throw new IllegalArgumentException(
                    "AUTO_OFFSET_RESET은 latest 또는 earliest여야 한다: " + inputStartName);
        };
        Properties props = config();

        // 실험 기록에 남길 수 있게, 결과에 영향을 주는 설정을 시작할 때 한 줄로 찍는다
        log.info("시작: application.id={} 입력={} 출력={} grace={}초 처리보장={} 캐시={} 읽기묶음={}바이트 처음위치={}",
                props.get(StreamsConfig.APPLICATION_ID_CONFIG), inputTopic, outputTopic, grace.toSeconds(),
                props.get(StreamsConfig.PROCESSING_GUARANTEE_CONFIG),
                props.getOrDefault(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, "기본값"),
                props.get(FETCH_BYTES_CONFIG),
                inputStartName);

        Topology topology = EditCountsTopology.build(inputTopic, outputTopic, grace, inputStart);
        log.info("토폴로지\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch stopped = new CountDownLatch(1);

        streams.setStateListener((newState, oldState) -> {
            log.info("상태 {} -> {}", oldState, newState);
            if (newState == KafkaStreams.State.ERROR || newState == KafkaStreams.State.NOT_RUNNING) {
                stopped.countDown();
            }
        });
        // 처리 중 예외가 나면 앱 전체를 멈춘다. 컨테이너가 종료 코드 1로 끝나고 restart 정책이 다시 띄운다
        streams.setUncaughtExceptionHandler(e -> {
            log.error("스트림 스레드에서 처리하지 못한 예외", e);
            return StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        // docker stop(SIGTERM)을 받으면 진행 중인 트랜잭션을 마무리하고 닫는다.
        // 강제 종료(SIGKILL)는 이 훅을 거치지 않는다
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("종료 신호를 받았다. 닫는 중");
            streams.close(Duration.ofSeconds(20));
        }, "shutdown-hook"));

        streams.start();
        stopped.await();

        if (streams.state() == KafkaStreams.State.ERROR) {
            streams.close(Duration.ofSeconds(20));
            System.exit(1);
        }
    }

    static Properties config() {
        Properties props = new Properties();
        // 컨슈머 그룹 이름이자 내부 토픽(리파티션, 상태 변경 로그) 이름의 앞부분
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, env("APPLICATION_ID", "wiki-edit-counts"));
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BOOTSTRAP", "localhost:9092"));
        // exactly_once_v2: 상태 변경, 출력, 입력 오프셋 커밋을 한 트랜잭션으로 묶는다.
        // at_least_once로 바꾸면 강제 종료 뒤 같은 이벤트를 다시 세는 것을 볼 수 있다 (실험 S2)
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                env("PROCESSING_GUARANTEE", StreamsConfig.EXACTLY_ONCE_V2));
        // 창별 개수를 담는 RocksDB 파일 위치. compose에서는 volume에 둔다
        props.put(StreamsConfig.STATE_DIR_CONFIG, env("STATE_DIR", "/tmp/kafka-streams"));
        // 상태 저장소 앞의 메모리 캐시(바이트). 비워 두면 Kafka Streams 기본값(10MB). 실험 S2에서는 0
        String cacheBytes = System.getenv("STATESTORE_CACHE_MAX_BYTES");
        if (cacheBytes != null && !cacheBytes.isBlank()) {
            props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, Long.parseLong(cacheBytes));
        }
        // 원본 토픽의 파티션 하나에서 한 번에 가져오는 양(바이트). 컨슈머 기본값은 1MB.
        // 컨슈머는 한 파티션에서 가져온 묶음을 다 넘긴 뒤에야 다음 파티션으로 넘어간다. 실시간일 때는 묶음이 작아
        // 상관없지만, 밀린 것을 따라잡을 때는 1MB(이 토픽에서 약 2분치)씩 한 파티션만 앞서 나간다.
        // 세 파티션은 위키별로 다시 묶는 리파티션 토픽에서 합쳐지므로, 뒤따라온 두 파티션의 레코드는
        // 창이 이미 닫힌 뒤에 도착해 버려진다 (2026-12-19 정지 실험: 멈춘 10분 구간 편집의 3분의 2).
        // 묶음을 grace보다 충분히 짧게 잡는다. 32KB는 파티션당 초당 약 11건, 건당 약 740바이트일 때 약 4초치다
        props.put(FETCH_BYTES_CONFIG, Integer.parseInt(env("MAX_PARTITION_FETCH_BYTES", "32768")));
        return props;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
