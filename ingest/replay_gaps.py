"""raw에서 빠진 Kafka 오프셋 구간을 찾아, 그 구간만 Kafka에서 다시 읽어 raw에 채운다.

컨슈머는 파티션마다 오프셋 순서대로 적재하므로, raw에 있는 두 오프셋 사이가 비어 있으면
그 메시지는 처리 완료로 커밋됐는데 raw에는 없는 것, 즉 유실이다. Kafka가 아직 보관 중인 구간이면 되살릴 수 있다.

    python ingest/replay_gaps.py --dry-run     # 빈 구간만 보여 준다
    python ingest/replay_gaps.py               # 빈 구간을 다시 읽어 넣는다

raw-loader 그룹의 오프셋은 건드리지 않는다. 별도 그룹으로 특정 오프셋을 직접 지정해(assign) 읽고 커밋하지 않는다.
"""
import argparse
import logging
import time

import clickhouse_connect
from clickhouse_connect.driver.client import Client
from confluent_kafka import Consumer, KafkaException, TopicPartition

from ingest.consumer import BOOTSTRAP, CLICKHOUSE, COLUMNS, TABLE, TOPIC, to_row

log = logging.getLogger("replay_gaps")

# 파티션마다, raw에 있는 오프셋을 정렬해 바로 앞 오프셋과 1보다 많이 차이 나는 곳을 찾는다
GAPS_SQL = f"""
select p, prev + 1 as gap_from, o - 1 as gap_to
from (
    select kafka_partition as p, kafka_offset as o,
           lagInFrame(kafka_offset) over (
               partition by kafka_partition order by kafka_offset
               rows between 1 preceding and current row) as prev,
           row_number() over (partition by kafka_partition order by kafka_offset) as n
    from (select distinct kafka_partition, kafka_offset from {TABLE} where kafka_partition >= 0)
)
where n > 1 and o - prev > 1
order by p, gap_from
"""


def find_gaps(client: Client) -> list[tuple[int, int, int]]:
    """(파티션, 빈 구간 시작, 빈 구간 끝) 목록. 끝은 포함한다."""
    return [tuple(row) for row in client.query(GAPS_SQL).result_rows]


def read_range(kafka: Consumer, partition: int, start: int, end: int) -> list[list[object]]:
    """한 파티션의 [start, end] 오프셋을 Kafka에서 읽어 raw 행으로 바꾼다."""
    kafka.assign([TopicPartition(TOPIC, partition, start)])
    rows: list[list[object]] = []
    while True:
        messages = kafka.consume(num_messages=500, timeout=5.0)
        if not messages:
            raise RuntimeError(f"파티션 {partition}의 {start}~{end}를 다 읽기 전에 메시지가 끊겼습니다")
        for msg in messages:
            if msg.error():
                raise RuntimeError(msg.error())
            if msg.offset() > end:
                return rows
            rows.append(to_row(msg))
            if msg.offset() == end:
                return rows


def low_watermark(kafka: Consumer, partition: int) -> int:
    """파티션에 남아 있는 가장 오래된 오프셋. 처음 접속 직후에는 연결이 바뀌며 요청이 끊길 수 있어 몇 번 다시 묻는다."""
    for attempt in range(5):
        try:
            low, _high = kafka.get_watermark_offsets(TopicPartition(TOPIC, partition), timeout=10)
            return low
        except KafkaException:
            if attempt == 4:
                raise
            time.sleep(1)
    raise AssertionError("unreachable")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="빈 구간만 보여 주고 아무것도 넣지 않는다")
    args = parser.parse_args()

    client = clickhouse_connect.get_client(**CLICKHOUSE)
    gaps = find_gaps(client)
    if not gaps:
        log.info("빈 오프셋 구간이 없습니다")
        return
    for partition, start, end in gaps:
        log.info("파티션 %d: 오프셋 %d~%d (%d건) 빔", partition, start, end, end - start + 1)
    if args.dry_run:
        return

    kafka = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "raw-gap-replayer",   # raw-loader와 다른 그룹. 아래에서 커밋하지 않는다
        "enable.auto.commit": False,
    })
    try:
        kafka.list_topics(TOPIC, timeout=10)   # 메타데이터(브로커 주소, 파티션)를 먼저 받아 둔다
        for partition, start, end in gaps:
            low = low_watermark(kafka, partition)
            if start < low:
                log.error("파티션 %d: %d~%d는 Kafka 보관 기간이 지나 되살릴 수 없습니다 (가장 오래된 오프셋 %d)",
                          partition, start, end, low)
                continue
            rows = read_range(kafka, partition, start, end)
            client.insert(TABLE, rows, column_names=COLUMNS)
            log.info("파티션 %d: %d~%d에서 %d건을 다시 넣었습니다", partition, start, end, len(rows))
    finally:
        kafka.close()


if __name__ == "__main__":
    main()
