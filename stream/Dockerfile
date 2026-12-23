# Kafka Streams 앱 이미지. 빌드 단계에서 실행 파일 묶음을 만들고, 실행 단계에는 JRE와 그 묶음만 담는다.
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
# 빌드 설정만 먼저 복사해 의존성을 받아 둔다. 코드만 바뀌면 이 층은 캐시를 다시 쓴다
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle gradle
RUN ./gradlew --no-daemon dependencies > /dev/null
COPY src src
# 테스트는 맥에서 ./gradlew test로 돌린다. 이미지에는 실행 파일만 만든다
RUN ./gradlew --no-daemon installDist

FROM eclipse-temurin:21-jre
WORKDIR /app
# root가 아닌 사용자로 실행한다. 상태 폴더를 미리 만들어 두면,
# 처음 붙는 Docker named volume이 이 소유권을 그대로 물려받아 RocksDB 파일을 쓸 수 있다.
RUN useradd --create-home --uid 10001 app \
    && mkdir -p /var/lib/kafka-streams \
    && chown app:app /var/lib/kafka-streams
COPY --from=build /src/build/install/stream /app
USER app

# 힙 512MB로 시작한다. 창별 개수는 RocksDB(힙 밖)에 있어 힙을 많이 쓰지 않는다.
# -javaagent: Kafka Streams의 JMX 지표를 9404 포트에서 Prometheus 형식으로 내놓는다
ENV STATE_DIR=/var/lib/kafka-streams \
    JAVA_OPTS="-Xmx512m -javaagent:/app/agent/jmx_prometheus_javaagent.jar=9404:/app/agent/jmx-exporter.yml"
EXPOSE 9404
ENTRYPOINT ["/app/bin/stream"]
