// 위키별 1분 편집 수를 세는 Kafka Streams 앱.
// `./gradlew build`로 컴파일과 테스트, `./gradlew installDist`로 실행 파일 묶음(build/install/stream)을 만든다.
plugins {
    application
}

repositories {
    mavenCentral()
}

java {
    // 맥에 설치된 JDK 21(Corretto)과 Docker 이미지의 Temurin 21을 Gradle이 찾아 쓴다
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

val kafkaVersion = "4.4.0"

// Prometheus JMX exporter. 앱 코드가 쓰는 라이브러리가 아니라 JVM에 붙이는 agent라서 따로 받는다.
// Maven Central의 이 좌표에는 1.0.1까지 있다 (2026-12-19 확인)
val jmxAgent: Configuration by configurations.creating {
    isTransitive = false
}

dependencies {
    jmxAgent("io.prometheus.jmx:jmx_prometheus_javaagent:1.0.1")

    implementation("org.apache.kafka:kafka-streams:$kafkaVersion")
    // JSON 읽기·쓰기. kafka-streams 4.4.0이 쓰는 버전과 맞춘다
    implementation("com.fasterxml.jackson.core:jackson-databind:2.21.7")
    // 로그. Kafka가 쓰는 slf4j 1.7에 맞춘다. 출력 설정은 src/main/resources/simplelogger.properties
    implementation("org.slf4j:slf4j-api:1.7.36")
    runtimeOnly("org.slf4j:slf4j-simple:1.7.36")

    // TopologyTestDriver: 브로커 없이 레코드 시각을 직접 넣어 창과 grace를 시험한다
    testImplementation("org.apache.kafka:kafka-streams-test-utils:$kafkaVersion")
    testImplementation(platform("org.junit:junit-bom:5.14.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass = "io.github.dybyte.wikiedits.stream.App"
}

distributions {
    main {
        contents {
            // 실행 파일 묶음의 agent/ 아래에 넣는다. 설정 파일(src/main/dist/agent/jmx-exporter.yml)도 같은 곳으로 간다
            from(jmxAgent) {
                into("agent")
                rename { "jmx_prometheus_javaagent.jar" }
            }
        }
    }
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed", "skipped")
    }
}
