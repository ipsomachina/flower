"""Consume PostgreSQL CopyBoth frames with explicit durable feedback positions."""

import select
import struct
import time

from psycopg import pq


class ReplicationStream:
    """One pgoutput sender. Only its consumer advances the flushed commit LSN."""

    def __init__(self, pgconn, slot, confirmed, publication):
        self.pg = pgconn
        self.confirmed = confirmed
        self.last_feedback = time.monotonic()
        # The slot and publication names are connector constants or derived from
        # a catalog OID. All three are rendered as protocol tokens, not SQL data.
        start = f"{confirmed >> 32:X}/{confirmed & 0xFFFFFFFF:X}"
        command = (f"START_REPLICATION SLOT {slot} LOGICAL {start} "
                   f"(proto_version '1', publication_names '{publication}', messages 'true')")
        result = self.pg.exec_(command.encode("ascii"))
        if result.status != pq.ExecStatus.COPY_BOTH:
            raise ConnectionError(result.error_message.decode(errors="replace") or "PostgreSQL refused replication")

    def feedback(self, confirmed=None):
        if confirmed is not None:
            self.confirmed = max(self.confirmed, confirmed)
        # PostgreSQL timestamps are microseconds since 2000-01-01 UTC.
        now = time.time_ns() // 1000 - 946684800000000
        frame = struct.pack("!cQQQqB", b"r", self.confirmed, self.confirmed, self.confirmed, now, 0)
        deadline = time.monotonic() + 10
        queued = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out sending durable replication feedback")
            if not queued:
                queued = bool(self.pg.put_copy_data(frame))
            if self.pg.flush() == 0 and queued:
                break
            readable, _, _ = select.select([self.pg.socket], [self.pg.socket], [], remaining)
            if readable:
                # The sender can be waiting for us to drain its input before
                # reading our status frame. libpq retains the frames for read().
                self.pg.consume_input()
        self.last_feedback = time.monotonic()

    def read(self):
        if time.monotonic() - self.last_feedback >= 1:
            self.feedback()
        count, data = self.pg.get_copy_data(1)
        if count == 0:
            if select.select([self.pg.socket], [], [], .1)[0]:
                self.pg.consume_input()
            return None
        if count < 0:
            raise ConnectionError("replication stream ended; inspect the slot and resume")
        if data[0] == ord("w") and count >= 25:
            return data[25:]
        if data[0] == ord("k") and count == 18:
            # walEnd includes unrelated or unread WAL. Even a requested
            # keepalive reply must use our last *durable* commit position.
            if data[17]:
                self.feedback()
            return None
        raise ConnectionError("invalid PostgreSQL replication frame")
