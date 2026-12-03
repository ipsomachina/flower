"""Wire-level refusals that must occur before target apply or WAL feedback."""

import struct
import unittest
from unittest.mock import Mock, patch

from pgoutput import MAX_CHANGES, RebuildRequired, SchemaMismatch, Transactions
from psycopg import pq
from replication import ReplicationStream

OID = 5169


def column(value):
    if value is None:
        return b"n"
    if value is ...:
        return b"u"
    text = value.encode()
    return b"t" + struct.pack("!I", len(text)) + text


def row(*values):
    return struct.pack("!H", len(values)) + b"".join(column(value) for value in values)


def transaction():
    decoder = Transactions(OID, "checkpoint")
    decoder.feed(b"B" + struct.pack("!QQI", 12, 0, 7))
    layout = [(1, "id", 25), (0, "route", 25), (0, "stops", 20)]
    cols = b"".join(bytes([key]) + name.encode() + b"\0" + struct.pack("!Ii", typ, -1)
                    for key, name, typ in layout)
    decoder.feed(b"R" + struct.pack("!I", OID) + b"public\0route_plan\0d\0\x03" + cols)
    return decoder


class PgoutputTest(unittest.TestCase):
    def test_move_retains_unchanged_toast_and_null_clears(self):
        decoder = transaction()
        prefix = b"U" + struct.pack("!I", OID)
        decoder.feed(prefix + b"K" + row("first", None, None) +
                     b"N" + row("second", ..., "9223372036854775807"))
        decoder.feed(prefix + b"N" + row("second", None, "-9223372036854775808"))
        end, changes, at_marker, _ = decoder.feed(b"C" + struct.pack("!BQQq", 0, 12, 16, 0))
        self.assertEqual((end, at_marker), (16, False))
        self.assertEqual(changes, [
            {"op": "move", "old_id": "first", "id": "second", "stops": "9223372036854775807"},
            {"op": "patch", "id": "second", "route": None, "stops": "-9223372036854775808"},
        ])

    def test_transaction_size_never_splits_a_commit(self):
        decoder = transaction()
        delete = b"D" + struct.pack("!I", OID) + b"K" + row("key", None, None)
        for _ in range(MAX_CHANGES):
            self.assertIsNone(decoder.feed(delete))
        with self.assertRaisesRegex(RebuildRequired, "exceeds"):
            decoder.feed(delete)
        with self.assertRaisesRegex(RebuildRequired, "TRUNCATE"):
            transaction().feed(b"T" + struct.pack("!IBI", 1, 0, OID))

    def test_only_a_toastable_column_can_be_absent_in_a_new_tuple(self):
        for stops in (None, ...):
            update = b"U" + struct.pack("!I", OID) + b"N" + row("first", ..., stops)
            with self.assertRaisesRegex(SchemaMismatch, "non-null bigint"):
                transaction().feed(update)

    def test_bad_relation_and_false_commit(self):
        decoder = transaction()
        with self.assertRaisesRegex(SchemaMismatch, "unknown relation"):
            decoder.feed(b"D" + struct.pack("!I", OID + 1) + b"K" + row("key", None, None))
        with self.assertRaisesRegex(SchemaMismatch, "commit position"):
            transaction().feed(b"C" + struct.pack("!BQQq", 0, 10, 16, 0))

class FeedbackTest(unittest.TestCase):
    def stream(self):
        pg = Mock(socket=42)
        pg.exec_.return_value.status = pq.ExecStatus.COPY_BOTH
        return ReplicationStream(pg, "slot", 12, "pub")

    def test_feedback_drains_readable_input_while_waiting_for_writable(self):
        stream = self.stream()
        stream.pg.put_copy_data.side_effect = [0, 1]
        stream.pg.flush.side_effect = [1, 1, 0]
        with patch("replication.select.select", side_effect=[([42], [], []), ([], [42], [])]) as wait:
            stream.feedback(15)
        self.assertTrue(all(call.args[:2] == ([42], [42]) for call in wait.call_args_list))
        stream.pg.consume_input.assert_called_once_with()
        attempts = [call.args[0] for call in stream.pg.put_copy_data.call_args_list]
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertEqual(struct.unpack("!cQQQqB", attempts[0])[:4], (b"r", 15, 15, 15))

    def test_feedback_deadline_applies_to_a_constantly_ready_socket(self):
        stream = self.stream()
        stream.pg.put_copy_data.return_value = stream.pg.flush.return_value = 1
        with (patch("replication.time.monotonic", side_effect=[0, 1, 9, 10]),
              patch("replication.select.select", return_value=([42], [42], [])),
              self.assertRaisesRegex(TimeoutError, "sending durable replication feedback")):
            stream.feedback()
        self.assertEqual(stream.pg.consume_input.call_count, 2)
        stream.pg.put_copy_data.assert_called_once()
