"""Monotonic recovery-head authority for composed FileVisor checkpoints.

SQLite is a local reference authority. Its database must be protected
independently from checkpoint rollback; this is not a distributed quorum or a
defense against an attacker who can rewrite the authority database itself.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import sqlite3
from typing import Mapping, Protocol, runtime_checkable

from .contracts import digest
from .recovery import RecoveryEnvelope

_HEX = re.compile(r"[0-9a-f]{64}\Z")
_HEAD_SCHEMA = "filevisor.recovery-lineage-head.v1"
_META_SCHEMA = "filevisor.sqlite-recovery-lineage-authority.v2"


class RecoveryLineageError(ValueError):
    """A recovery head is invalid, incompatible, stale, or unverifiable."""


class RecoveryLineageConflict(RecoveryLineageError):
    """The authority head advanced or changed since the caller observed it."""


def _identity_fields(machine_id, incarnation, owner_term, membership_digest, genesis_digest):
    if not isinstance(machine_id, str) or not machine_id or len(machine_id) > 256:
        raise ValueError("machine_id must be non-empty text of at most 256 characters")
    if type(incarnation) is not int or incarnation < 1:
        raise ValueError("incarnation must be a positive integer")
    if type(owner_term) is not int or owner_term < 1:
        raise ValueError("owner_term must be a positive integer")
    for name, value in (("membership_digest", membership_digest), ("genesis_digest", genesis_digest)):
        if not isinstance(value, str) or not _HEX.fullmatch(value):
            raise ValueError(f"{name} must be a SHA-256 digest")
    return {
        "machine_id": machine_id,
        "incarnation": incarnation,
        "owner_term": owner_term,
        "membership_digest": membership_digest,
        "genesis_digest": genesis_digest,
    }


@dataclass(frozen=True)
class RecoveryLineageHead:
    """Digest-bound identity and generation of the currently authorized checkpoint."""

    machine_id: str
    incarnation: int
    owner_term: int
    membership_digest: str
    generation: int
    journal_sequence: int
    journal_receipt: str
    previous_head_digest: str
    envelope_digest: str
    head_digest: str = ""

    def __post_init__(self):
        _identity_fields(
            self.machine_id, self.incarnation, self.owner_term,
            self.membership_digest, self.previous_head_digest,
        )
        if type(self.generation) is not int or self.generation < 1:
            raise RecoveryLineageError("generation must be a positive integer")
        if type(self.journal_sequence) is not int or self.journal_sequence < 0:
            raise RecoveryLineageError("journal_sequence must be non-negative")
        if not isinstance(self.journal_receipt, str) or not _HEX.fullmatch(self.journal_receipt):
            raise RecoveryLineageError("journal_receipt must be a SHA-256 receipt")
        if not isinstance(self.envelope_digest, str) or not _HEX.fullmatch(self.envelope_digest):
            raise RecoveryLineageError("envelope_digest must be a SHA-256 digest")
        expected = digest("filevisor.recovery-lineage-head.v1", self._body())
        if self.head_digest == "":
            object.__setattr__(self, "head_digest", expected)
        elif not isinstance(self.head_digest, str) or not _HEX.fullmatch(self.head_digest) or self.head_digest != expected:
            raise RecoveryLineageError("recovery lineage head digest mismatch")

    def _body(self):
        return {
            "schema": _HEAD_SCHEMA,
            "machine_id": self.machine_id,
            "incarnation": self.incarnation,
            "owner_term": self.owner_term,
            "membership_digest": self.membership_digest,
            "generation": self.generation,
            "journal_sequence": self.journal_sequence,
            "journal_receipt": self.journal_receipt,
            "previous_head_digest": self.previous_head_digest,
            "envelope_digest": self.envelope_digest,
        }

    @classmethod
    def create(cls, *, machine_id, incarnation, owner_term, membership_digest,
               generation, journal_sequence, journal_receipt, previous_head_digest, envelope_digest):
        return cls(
            machine_id, incarnation, owner_term, membership_digest,
            generation, journal_sequence, journal_receipt, previous_head_digest, envelope_digest,
        )

    def verify(self):
        try:
            return self.head_digest == digest("filevisor.recovery-lineage-head.v1", self._body())
        except (TypeError, ValueError):
            return False

    def to_dict(self):
        if not self.verify():
            raise RecoveryLineageError("head failed integrity verification")
        return {**self._body(), "head_digest": self.head_digest}

    @classmethod
    def from_dict(cls, value):
        fields = {
            "schema", "machine_id", "incarnation", "owner_term",
            "membership_digest", "generation", "journal_sequence", "journal_receipt",
            "previous_head_digest", "envelope_digest", "head_digest",
        }
        if not isinstance(value, Mapping) or set(value) != fields or value["schema"] != _HEAD_SCHEMA:
            raise RecoveryLineageError("recovery lineage head schema mismatch")
        try:
            return cls(
                value["machine_id"], value["incarnation"], value["owner_term"],
                value["membership_digest"], value["generation"],
                value["journal_sequence"], value["journal_receipt"],
                value["previous_head_digest"], value["envelope_digest"], value["head_digest"],
            )
        except (TypeError, ValueError) as exc:
            if isinstance(exc, RecoveryLineageError):
                raise
            raise RecoveryLineageError("invalid recovery lineage head") from exc


@runtime_checkable
class RecoveryLineageAuthority(Protocol):
    """Minimal authority contract: read the head and atomically compare-and-advance it."""

    def read_head(self) -> RecoveryLineageHead | None: ...

    def compare_and_swap(
        self, expected_head_digest: str, candidate: RecoveryLineageHead
    ) -> RecoveryLineageHead: ...


class SQLiteRecoveryLineageAuthority:
    """Single-host durable CAS authority backed by SQLite's transactional writer lock.

    An append-only head history is retained and checked on every read. This
    protects against accidental row edits and interrupted pointer updates, but
    not rollback/replacement of the complete SQLite database.
    """

    def __init__(
        self, path: str | Path, *, machine_id: str, incarnation: int,
        owner_term: int, membership_digest: str, genesis_digest: str,
        busy_timeout_seconds: float = 10.0,
    ):
        self.path = Path(path)
        self.identity = _identity_fields(
            machine_id, incarnation, owner_term, membership_digest, genesis_digest
        )
        if (
            isinstance(busy_timeout_seconds, bool)
            or not isinstance(busy_timeout_seconds, (int, float))
            or not 0 < busy_timeout_seconds <= 120
        ):
            raise ValueError("busy_timeout_seconds must be in (0, 120]")
        self.busy_timeout_seconds = float(busy_timeout_seconds)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self):
        connection = sqlite3.connect(
            str(self.path), timeout=self.busy_timeout_seconds, isolation_level=None
        )
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute(f"PRAGMA busy_timeout={int(self.busy_timeout_seconds * 1000)}")
        return connection

    def _expected_metadata(self):
        return {
            "schema": _META_SCHEMA,
            "machine_id": self.identity["machine_id"],
            "incarnation": str(self.identity["incarnation"]),
            "owner_term": str(self.identity["owner_term"]),
            "membership_digest": self.identity["membership_digest"],
            "genesis_digest": self.identity["genesis_digest"],
        }

    def _initialize(self):
        connection = self._connect()
        try:
            connection.execute("PRAGMA journal_mode=DELETE")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS lineage_meta "
                "(key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL)"
            )
            head_columns = (
                "machine_id TEXT NOT NULL, incarnation INTEGER NOT NULL, "
                "owner_term INTEGER NOT NULL, membership_digest TEXT NOT NULL, "
                "generation INTEGER NOT NULL, journal_sequence INTEGER NOT NULL, "
                "journal_receipt TEXT NOT NULL, "
                "previous_head_digest TEXT NOT NULL, envelope_digest TEXT NOT NULL, "
                "head_digest TEXT NOT NULL"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS lineage_head "
                f"(singleton INTEGER PRIMARY KEY CHECK(singleton=1), {head_columns})"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS lineage_history ("
                "history_id INTEGER PRIMARY KEY, "
                "machine_id TEXT NOT NULL, incarnation INTEGER NOT NULL, "
                "owner_term INTEGER NOT NULL, membership_digest TEXT NOT NULL, "
                "generation INTEGER NOT NULL UNIQUE, journal_sequence INTEGER NOT NULL, "
                "journal_receipt TEXT NOT NULL, "
                "previous_head_digest TEXT NOT NULL, envelope_digest TEXT NOT NULL, "
                "head_digest TEXT NOT NULL UNIQUE)"
            )
            connection.execute("BEGIN IMMEDIATE")
            existing = dict(connection.execute("SELECT key, value FROM lineage_meta"))
            expected = self._expected_metadata()
            if not existing:
                connection.executemany(
                    "INSERT INTO lineage_meta(key, value) VALUES(?, ?)",
                    sorted(expected.items()),
                )
            elif existing != expected:
                raise RecoveryLineageError(
                    "authority database identity or schema differs from configured lineage"
                )
            connection.commit()
        except Exception as exc:
            if connection.in_transaction:
                connection.rollback()
            if isinstance(exc, RecoveryLineageError):
                raise
            if isinstance(exc, sqlite3.DatabaseError):
                raise RecoveryLineageError("authority database is corrupt or unavailable") from exc
            raise
        finally:
            connection.close()

    def _check_metadata(self, connection):
        actual = dict(connection.execute("SELECT key, value FROM lineage_meta"))
        if actual != self._expected_metadata():
            raise RecoveryLineageError("authority database metadata mismatch")

    @staticmethod
    def _head_from_row(row):
        try:
            return RecoveryLineageHead(*row)
        except (TypeError, ValueError) as exc:
            raise RecoveryLineageError("stored recovery head failed validation") from exc

    def _validate_head_identity(self, head):
        if (
            head.machine_id != self.identity["machine_id"]
            or head.incarnation != self.identity["incarnation"]
            or head.owner_term != self.identity["owner_term"]
            or head.membership_digest != self.identity["membership_digest"]
        ):
            raise RecoveryLineageError("stored recovery head belongs to another lineage")

    def _load_head(self, connection):
        rows = connection.execute(
            "SELECT machine_id, incarnation, owner_term, membership_digest, "
            "generation, journal_sequence, journal_receipt, previous_head_digest, envelope_digest, head_digest "
            "FROM lineage_history ORDER BY generation"
        ).fetchall()
        previous_digest = self.identity["genesis_digest"]
        previous_sequence = -1
        latest = None
        for expected_generation, row in enumerate(rows, start=1):
            head = self._head_from_row(row)
            self._validate_head_identity(head)
            if (
                head.generation != expected_generation
                or head.previous_head_digest != previous_digest
                or head.journal_sequence <= previous_sequence
            ):
                raise RecoveryLineageError("stored recovery lineage history is discontinuous")
            previous_digest = head.head_digest
            previous_sequence = head.journal_sequence
            latest = head

        current_row = connection.execute(
            "SELECT machine_id, incarnation, owner_term, membership_digest, "
            "generation, journal_sequence, journal_receipt, previous_head_digest, envelope_digest, head_digest "
            "FROM lineage_head WHERE singleton=1"
        ).fetchone()
        current = None if current_row is None else self._head_from_row(current_row)
        if current != latest:
            raise RecoveryLineageError("current head does not match append-only lineage history")
        return latest

    def _integrity_check(self, connection):
        result = connection.execute("PRAGMA integrity_check").fetchone()
        if result is None or result[0] != "ok":
            raise RecoveryLineageError("authority database integrity check failed")

    def read_head(self):
        connection = self._connect()
        try:
            self._integrity_check(connection)
            self._check_metadata(connection)
            return self._load_head(connection)
        except sqlite3.DatabaseError as exc:
            raise RecoveryLineageError("authority database is corrupt or unavailable") from exc
        finally:
            connection.close()

    def compare_and_swap(self, expected_head_digest, candidate):
        if not isinstance(expected_head_digest, str) or not _HEX.fullmatch(expected_head_digest):
            raise ValueError("expected_head_digest must be a SHA-256 digest")
        if not isinstance(candidate, RecoveryLineageHead) or not candidate.verify():
            raise TypeError("candidate must be a valid RecoveryLineageHead")
        self._validate_head_identity(candidate)
        if candidate.previous_head_digest != expected_head_digest:
            raise RecoveryLineageError("candidate predecessor differs from compare-and-swap expectation")

        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            self._check_metadata(connection)
            current = self._load_head(connection)

            # Exact retry is safe after a lost acknowledgement.
            if current == candidate:
                connection.commit()
                return current

            actual = current.head_digest if current is not None else self.identity["genesis_digest"]
            next_generation = current.generation + 1 if current is not None else 1
            if actual != expected_head_digest:
                raise RecoveryLineageConflict("authority head advanced since the observed predecessor")
            if candidate.generation != next_generation:
                raise RecoveryLineageError("candidate generation is not the next monotonic generation")
            if current is not None and candidate.journal_sequence <= current.journal_sequence:
                raise RecoveryLineageConflict("candidate journal frontier is not newer than the current head")

            values = (
                candidate.machine_id, candidate.incarnation, candidate.owner_term,
                candidate.membership_digest, candidate.generation, candidate.journal_sequence,
                candidate.journal_receipt, candidate.previous_head_digest,
                candidate.envelope_digest, candidate.head_digest,
            )
            connection.execute(
                "INSERT INTO lineage_history(machine_id, incarnation, owner_term, "
                "membership_digest, generation, journal_sequence, journal_receipt, previous_head_digest, "
                "envelope_digest, head_digest) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                values,
            )
            connection.execute(
                "INSERT INTO lineage_head(singleton, machine_id, incarnation, owner_term, "
                "membership_digest, generation, journal_sequence, journal_receipt, previous_head_digest, "
                "envelope_digest, head_digest) VALUES(1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(singleton) DO UPDATE SET machine_id=excluded.machine_id, "
                "incarnation=excluded.incarnation, owner_term=excluded.owner_term, "
                "membership_digest=excluded.membership_digest, generation=excluded.generation, "
                "journal_sequence=excluded.journal_sequence, "
                "journal_receipt=excluded.journal_receipt, "
                "previous_head_digest=excluded.previous_head_digest, "
                "envelope_digest=excluded.envelope_digest, head_digest=excluded.head_digest",
                values,
            )
            connection.commit()
            return candidate
        except Exception as exc:
            if connection.in_transaction:
                connection.rollback()
            if isinstance(exc, (RecoveryLineageError, ValueError, TypeError)):
                raise
            if isinstance(exc, sqlite3.DatabaseError):
                raise RecoveryLineageError("authority database write failed") from exc
            raise
        finally:
            connection.close()


class RecoveryLineage:
    """Seal and verify RecoveryEnvelope instances against a monotonic current head."""

    def __init__(
        self, authority: RecoveryLineageAuthority, *, machine_id: str,
        incarnation: int, owner_term: int, membership_digest: str,
        genesis_digest: str,
    ):
        if not callable(getattr(authority, "read_head", None)) or not callable(
            getattr(authority, "compare_and_swap", None)
        ):
            raise TypeError("authority must implement read_head and compare_and_swap")
        self.authority = authority
        self.identity = _identity_fields(
            machine_id, incarnation, owner_term, membership_digest, genesis_digest
        )

    def _validate_head(self, head):
        if head is None:
            return
        if not isinstance(head, RecoveryLineageHead) or not head.verify():
            raise RecoveryLineageError("authority returned an invalid current head")
        for field in ("machine_id", "incarnation", "owner_term", "membership_digest"):
            if getattr(head, field) != self.identity[field]:
                raise RecoveryLineageError("current head belongs to another machine lineage")

    def read_head(self):
        head = self.authority.read_head()
        self._validate_head(head)
        return head

    @staticmethod
    def _verify_envelope_cut(envelope, reader, ledger):
        if not isinstance(envelope, RecoveryEnvelope) or not envelope.verify():
            raise TypeError("envelope must be a valid RecoveryEnvelope")
        try:
            envelope.verify_against(reader, ledger)
        except Exception as exc:
            raise RecoveryLineageError(
                "envelope does not match the verified journal and recovered operation projection"
            ) from exc

    @staticmethod
    def _verify_journal_extension(reader, previous_head):
        """Require the new verified journal to contain the exact old terminal receipt."""
        if previous_head.journal_sequence == 0:
            if previous_head.journal_receipt != "00" * 32:
                raise RecoveryLineageError("empty prior journal head has a non-genesis receipt")
            return
        target_sequence = previous_head.journal_sequence - 1
        for frame in reader.frames():
            if frame.sequence == target_sequence:
                if frame.receipt.hex() != previous_head.journal_receipt:
                    raise RecoveryLineageConflict(
                        "new journal diverges from the previously sealed journal prefix"
                    )
                return
            if frame.sequence > target_sequence:
                break
        raise RecoveryLineageConflict(
            "new journal does not contain the previously sealed journal frontier"
        )

    def seal(self, envelope: RecoveryEnvelope, *, reader, ledger) -> RecoveryLineageHead:
        """Advance one generation only from a verified, continuous journal cut."""
        if not isinstance(envelope, RecoveryEnvelope) or not envelope.verify():
            raise TypeError("envelope must be a valid RecoveryEnvelope")
        current = self.read_head()
        sequence = envelope.session.journal.sequence
        receipt = envelope.session.journal.previous_receipt.hex()
        if current is not None and current.envelope_digest == envelope.envelope_digest:
            if current.journal_sequence != sequence or current.journal_receipt != receipt:
                raise RecoveryLineageError("sealed envelope metadata differs from current head")
            self._verify_envelope_cut(envelope, reader, ledger)
            return current
        if current is not None:
            if sequence <= current.journal_sequence:
                raise RecoveryLineageConflict("envelope journal frontier is not newer than the current head")
        self._verify_envelope_cut(envelope, reader, ledger)
        if current is not None:
            self._verify_journal_extension(reader, current)
        previous = current.head_digest if current is not None else self.identity["genesis_digest"]
        generation = current.generation + 1 if current is not None else 1
        candidate = RecoveryLineageHead.create(
            **{key: self.identity[key] for key in (
                "machine_id", "incarnation", "owner_term", "membership_digest"
            )},
            generation=generation,
            journal_sequence=sequence,
            journal_receipt=receipt,
            previous_head_digest=previous,
            envelope_digest=envelope.envelope_digest,
        )
        try:
            sealed = self.authority.compare_and_swap(previous, candidate)
        except RecoveryLineageConflict:
            observed = self.read_head()
            if observed == candidate:
                return observed
            raise
        self._validate_head(sealed)
        if sealed != candidate:
            raise RecoveryLineageError("authority returned a different head than the sealed candidate")
        return sealed

    def verify(self, envelope: RecoveryEnvelope, *, reader, ledger) -> RecoveryLineageHead:
        """Require an exact current head and a journal cut continuous with its anchor."""
        if not isinstance(envelope, RecoveryEnvelope) or not envelope.verify():
            raise TypeError("envelope must be a valid RecoveryEnvelope")
        current = self.read_head()
        if current is None:
            raise RecoveryLineageError("no recovery checkpoint has been sealed")
        if (
            current.envelope_digest != envelope.envelope_digest
            or current.journal_sequence != envelope.session.journal.sequence
            or current.journal_receipt != envelope.session.journal.previous_receipt.hex()
        ):
            raise RecoveryLineageConflict("checkpoint is not the current authorized recovery head")
        self._verify_envelope_cut(envelope, reader, ledger)
        return current


__all__ = [
    "RecoveryLineageError",
    "RecoveryLineageConflict",
    "RecoveryLineageHead",
    "RecoveryLineageAuthority",
    "SQLiteRecoveryLineageAuthority",
    "RecoveryLineage",
]
