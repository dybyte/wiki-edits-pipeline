import datetime as dt
import json
import signal
import unittest
from unittest.mock import patch

from ingest import consumer, producer


class FakeMessage:
    def __init__(self, payload: dict, partition: int = 2, offset: int = 41):
        self._value = json.dumps(payload).encode()
        self._partition = partition
        self._offset = offset

    def value(self):
        return self._value

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def error(self):
        return None


class RecordingClient:
    def __init__(self, events: list[str], error: Exception | None = None):
        self.events = events
        self.error = error

    def insert(self, table, batch, column_names):
        self.events.append("insert")
        if self.error:
            raise self.error


class RecordingConsumer:
    def __init__(self, events: list[str]):
        self.events = events

    def commit(self, asynchronous):
        self.events.append("commit")


class ConsumerTest(unittest.TestCase):
    def test_to_row_extracts_event_and_kafka_position(self):
        payload = {"meta": {"id": "event-1", "dt": "2026-11-18T12:34:56+00:00"}}

        row = consumer.to_row(FakeMessage(payload))

        self.assertEqual("event-1", row[0])
        self.assertEqual(dt.datetime(2026, 11, 18, 12, 34, 56, tzinfo=dt.timezone.utc), row[1])
        self.assertEqual(2, row[3])
        self.assertEqual(41, row[4])

    def test_flush_inserts_before_committing_offset(self):
        events: list[str] = []

        consumer.flush(RecordingClient(events), RecordingConsumer(events), [["row"]])

        self.assertEqual(["insert", "commit"], events)

    def test_flush_does_not_commit_when_insert_fails(self):
        events: list[str] = []

        with self.assertRaisesRegex(RuntimeError, "warehouse unavailable"):
            consumer.flush(
                RecordingClient(events, RuntimeError("warehouse unavailable")),
                RecordingConsumer(events),
                [["row"]],
            )

        self.assertEqual(["insert"], events)

    def test_fault_injection_exits_between_insert_and_commit(self):
        class InjectedCrash(Exception):
            pass

        events: list[str] = []
        with (
            patch.dict("os.environ", {consumer.CRASH_AFTER_INSERT_ENV: "1"}),
            patch("ingest.consumer.os._exit", side_effect=InjectedCrash),
            self.assertRaises(InjectedCrash),
        ):
            consumer.flush(RecordingClient(events), RecordingConsumer(events), [["row"]])

        self.assertEqual(["insert"], events)

    def test_stop_signal_during_consume_flushes_received_messages_before_commit(self):
        # 종료 신호가 consume()에서 기다리는 동안 온 상황을 흉내 낸다.
        # 그때 받은 두 건이 batch에 들어가 insert된 뒤에야 commit돼야 한다 (2026-12-16에 유실이 났던 경로).
        events: list[object] = []

        class StopDuringConsume:
            def __init__(self):
                self.calls = 0

            def consume(self, num_messages, timeout):
                self.calls += 1
                consumer.request_stop(signal.SIGTERM, None)
                if self.calls == 1:
                    return [
                        FakeMessage({"meta": {"id": "a", "dt": "2026-12-16T09:00:00+00:00"}}, offset=1),
                        FakeMessage({"meta": {"id": "b", "dt": "2026-12-16T09:00:01+00:00"}}, offset=2),
                    ]
                return []

            def commit(self, asynchronous):
                events.append("commit")

        class BatchRecordingClient:
            def insert(self, table, batch, column_names):
                events.append(("insert", [row[0] for row in batch]))

        with patch.object(consumer, "_stop_requested", False):
            consumer.consume_loop(StopDuringConsume(), BatchRecordingClient())

        self.assertEqual([("insert", ["a", "b"]), "commit"], events)


class ReplayGapsTest(unittest.TestCase):
    def test_read_range_returns_exactly_the_missing_offsets(self):
        from ingest import replay_gaps

        class FakeKafka:
            def __init__(self):
                self.assigned = None

            def assign(self, partitions):
                self.assigned = partitions[0]

            def consume(self, num_messages, timeout):
                start = self.assigned.offset
                return [
                    FakeMessage({"meta": {"id": f"e{o}", "dt": "2026-12-16T09:00:00+00:00"}}, partition=1, offset=o)
                    for o in range(start, start + 10)
                ]

        rows = replay_gaps.read_range(FakeKafka(), partition=1, start=100, end=103)

        self.assertEqual([100, 101, 102, 103], [row[4] for row in rows])


class ProducerTest(unittest.TestCase):
    def test_checkpoint_saves_only_after_all_messages_are_delivered(self):
        class FlushedProducer:
            def flush(self, timeout):
                return 0

        with patch("ingest.producer.save_checkpoint") as save:
            producer.checkpoint(FlushedProducer(), "sse-7", [])

        save.assert_called_once_with("sse-7")

    def test_checkpoint_does_not_advance_when_messages_remain(self):
        class BackloggedProducer:
            def flush(self, timeout):
                return 3

        with (
            patch("ingest.producer.save_checkpoint") as save,
            self.assertRaises(RuntimeError),
        ):
            producer.checkpoint(BackloggedProducer(), "sse-7", [])

        save.assert_not_called()


if __name__ == "__main__":
    unittest.main()
