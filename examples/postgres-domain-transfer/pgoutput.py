"""Decode the delivery profile of PostgreSQL 17 pgoutput protocol version 1."""

import struct


class RebuildRequired(ValueError):
    """The current checkpoint cannot be advanced by this connector."""


class SchemaMismatch(RebuildRequired):
    pass


class Reader:
    def __init__(self, data):
        self.data = data
        self.offset = 0

    def take(self, n):
        if n < 0 or self.offset + n > len(self.data):
            raise SchemaMismatch("truncated pgoutput message")
        result = self.data[self.offset:self.offset + n]
        self.offset += n
        return result

    def one(self):
        return self.take(1)

    def number(self, fmt):
        return struct.unpack("!" + fmt, self.take(struct.calcsize("!" + fmt)))[0]

    def string(self):
        start = self.offset
        while self.offset < len(self.data):
            self.offset += 1
            if self.data[self.offset - 1] == 0:
                return str(self.data[start:self.offset - 1], "utf-8")
        raise SchemaMismatch("unterminated pgoutput string")

    def done(self):
        if self.offset != len(self.data):
            raise SchemaMismatch("unexpected bytes after pgoutput message")


COLUMNS = ("id", "route", "stops")
# (replica identity flag, name, PostgreSQL built-in type OID, type modifier)
LAYOUT = [(1, "id", 25, -1), (0, "route", 25, -1), (0, "stops", 20, -1)]
MAX_CHANGES = 64
MAX_TX_BYTES = 96 * 1024
PREFIX = "flower.domain.v1"


def tuple_data(reader):
    if reader.number("H") != len(COLUMNS):
        raise SchemaMismatch("unexpected tuple width")
    result = {}
    for name in COLUMNS:
        kind = reader.one()
        if kind == b"t":
            result[name] = str(reader.take(reader.number("I")), "utf-8")
        elif kind == b"n":
            result[name] = None
        elif kind != b"u":
            raise SchemaMismatch("unsupported pgoutput column encoding")
        # 'u' is an unchanged TOAST value. Omit it from the patch.
    return result


class Transactions:
    def __init__(self, relation_oid, marker):
        self.oid = relation_oid
        self.marker = marker.encode("ascii") if marker else None
        self.changes = None
        self.saw_relation = False

    def feed(self, data):
        r = Reader(data)
        tag = r.one()
        if tag == b"B":
            if self.changes is not None:
                raise SchemaMismatch("nested pgoutput transaction")
            self.final = r.number("Q")
            r.take(12)  # commit time and XID
            self.changes = []
            self.bytes = 0
            self.at_marker = False
        elif tag == b"M":
            flags = r.number("B")
            r.take(8)
            prefix = r.string()
            size = r.number("I")
            if r.offset + size != len(data):
                raise SchemaMismatch("invalid logical message size")
            # Skip unrelated logical messages without making a second payload copy.
            payload_start = r.offset
            r.offset += size
            if prefix == "flower.domain.ddl.v1" and flags == 1:
                raise SchemaMismatch("planning DDL committed; verify the profile and run rebuild")
            if (self.marker is not None and flags == 1 and prefix == PREFIX
                    and size == len(self.marker) and data[payload_start:] == self.marker):
                if self.changes is None:
                    raise SchemaMismatch("transactional marker outside a transaction")
                self.at_marker = True
        elif self.changes is None:
            raise SchemaMismatch("pgoutput change outside a transaction")
        elif tag == b"C":
            flags, commit, end, _ = struct.unpack("!BQQq", r.take(25))
            r.done()
            if flags or commit != self.final or end < commit:
                raise SchemaMismatch("invalid pgoutput commit position")
            changes, self.changes = self.changes, None
            return end, changes, self.at_marker, self.bytes
        elif tag == b"O":
            # pgoutput can forward an update originally applied by a PG
            # subscriber. The local commit LSN still orders and identifies it.
            r.take(8)
            r.string()
        elif tag == b"R":
            oid, schema, table = r.number("I"), r.string(), r.string()
            identity = r.one()
            columns = [(r.number("B"), r.string(), r.number("I"), r.number("i"))
                       for _ in range(r.number("H"))]
            if ((oid, schema, table, identity) !=
                    (self.oid, "public", "route_plan", b"d") or columns != LAYOUT):
                raise SchemaMismatch("pgoutput relation differs from the v1 planning schema")
            self.saw_relation = True
        elif tag in (b"I", b"U", b"D"):
            if not self.saw_relation or r.number("I") != self.oid:
                raise SchemaMismatch("DML references an unknown relation")
            self.bytes += len(data)
            if self.bytes > MAX_TX_BYTES or len(self.changes) >= MAX_CHANGES:
                raise RebuildRequired("source transaction exceeds 64 changes or 96 KiB")
            section = r.one()
            old_id = None
            if section == b"K" and tag in (b"U", b"D"):
                old_id = tuple_data(r).get("id")
                if not old_id:
                    raise SchemaMismatch("old primary key is missing")
                if tag == b"U":
                    section = r.one()
            if tag == b"D" and old_id:
                self.changes.append({"op": "delete", "id": old_id})
            elif tag in (b"I", b"U") and section == b"N":
                values = tuple_data(r)
                if not values.get("id"):
                    raise SchemaMismatch("new primary key is missing")
                # pgoutput v1 supplies every non-TOASTed new column even for
                # updates. An omitted or NULL bigint is never an unchanged value.
                if values.get("stops") is None:
                    raise SchemaMismatch("new tuple is missing its non-null bigint")
                if tag == b"I" and len(values) != len(COLUMNS):
                    raise SchemaMismatch("missing value in inserted row")
                if old_id is not None and old_id != values["id"]:
                    self.changes.append({"op": "move", "old_id": old_id, **values})
                else:
                    self.changes.append({"op": "put" if tag == b"I" else "patch", **values})
            else:
                raise SchemaMismatch("unexpected tuple section")
        elif tag == b"T":
            raise RebuildRequired("TRUNCATE requires a fresh snapshot")
        else:
            raise SchemaMismatch(f"unsupported pgoutput message {tag!r}")
        r.done()
        return None
