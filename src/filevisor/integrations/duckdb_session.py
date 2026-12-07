"""Crash-safe deterministic DuckDB query execution over FileVisor sources.

This adapter checkpoints query intent and committed results, not a live DuckDB
connection. An in-memory DuckDB connection is never claimed to be serializable.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import math
from typing import Any, Mapping, Sequence
import uuid

from ..artifacts import ObservationLedger
from ..contracts import ObservationReceipt, RevisionPin, canonical_json, digest
from ..operations import OperationLedger, OperationLedgerError, OperationState, operation_identity

_RESULT_SCHEMA = "filevisor.duckdb-query-result.v1"
_ADAPTER_SCHEMA = "filevisor.duckdb-query-adapter.v1"


class DuckDBSessionError(ValueError):
    """A query is not eligible for deterministic FileVisor execution."""


@dataclass(frozen=True)
class DuckDBQueryResult:
    operation_id: str
    status: str
    result_bytes: bytes
    replayed: bool
    source_pins: tuple[Mapping[str, Any], ...]

    @property
    def result_digest(self) -> str:
        import hashlib
        return hashlib.sha256(self.result_bytes).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        import json
        return json.loads(self.result_bytes.decode("utf-8"))


def _pack_value(value: Any) -> Any:
    """Encode common DuckDB scalar/nested values without pickle or code execution."""
    if value is None or type(value) in (bool, int, str):
        return value
    if type(value) is float:
        if not math.isfinite(value):
            return {"$type": "float", "value": repr(value)}
        return value
    if isinstance(value, Decimal):
        return {"$type": "decimal", "value": str(value)}
    if isinstance(value, bytes):
        return {"$type": "bytes", "base64": base64.b64encode(value).decode("ascii")}
    if isinstance(value, datetime):
        return {"$type": "datetime", "value": value.isoformat()}
    if isinstance(value, date):
        return {"$type": "date", "value": value.isoformat()}
    if isinstance(value, time):
        return {"$type": "time", "value": value.isoformat()}
    if isinstance(value, timedelta):
        return {"$type": "timedelta", "microseconds": int(value.total_seconds() * 1_000_000)}
    if isinstance(value, uuid.UUID):
        return {"$type": "uuid", "value": str(value)}
    if isinstance(value, (list, tuple)):
        return [_pack_value(item) for item in value]
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise DuckDBSessionError("DuckDB STRUCT/MAP result keys must be strings")
        return {key: _pack_value(item) for key, item in value.items()}
    raise DuckDBSessionError(f"unsupported DuckDB result type: {type(value).__name__}")


def _pack_result(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> bytes:
    return canonical_json({
        "schema": _RESULT_SCHEMA,
        "columns": list(columns),
        "rows": [[_pack_value(value) for value in row] for row in rows],
    })


def _source_pin_dict(pin: RevisionPin) -> dict[str, Any]:
    return {
        "source_id": pin.source_id, "revision_id": pin.revision_id,
        "strength": pin.strength, "etag": pin.etag,
        "last_modified": pin.last_modified, "size": pin.size,
    }


class DuckDBQuerySession:
    """Execute explicitly declared deterministic SELECTs and commit their results.

    The caller is responsible for ensuring registered UDFs and SQL functions are
    deterministic and side-effect-free. Only a single SELECT statement is
    admitted. The adapter records the source pins supplied by the filesystem.
    """

    def __init__(
        self, connection, filesystem, ledger: OperationLedger, *,
        namespace="duckdb.select", retain_observations=False,
    ):
        if not isinstance(ledger, OperationLedger):
            raise TypeError("ledger must be OperationLedger")
        if not isinstance(namespace, str) or not namespace or len(namespace) > 128:
            raise ValueError("namespace must be a non-empty string of at most 128 characters")
        if type(retain_observations) is not bool:
            raise TypeError("retain_observations must be a Boolean")
        self.connection = connection
        self.filesystem = filesystem
        self.ledger = ledger
        self.namespace = namespace
        self.retain_observations = retain_observations

    @staticmethod
    def backend_fingerprint() -> str:
        try:
            import duckdb
        except ModuleNotFoundError as exc:
            raise RuntimeError("DuckDB query sessions require the optional duckdb dependency") from exc
        return digest("filevisor.duckdb-backend.v1", {
            "adapter_schema": _ADAPTER_SCHEMA,
            "duckdb_version": duckdb.__version__,
        })

    @staticmethod
    def _validate_select(query: str) -> None:
        try:
            import duckdb
        except ModuleNotFoundError as exc:
            raise RuntimeError("DuckDB query sessions require the optional duckdb dependency") from exc
        if not isinstance(query, str) or not query.strip():
            raise DuckDBSessionError("query must be a non-empty SQL string")
        try:
            statements = duckdb.extract_statements(query)
        except Exception as exc:
            raise DuckDBSessionError("DuckDB could not parse the query") from exc
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise DuckDBSessionError("only one read-only SELECT statement is admitted")

    def execute(
        self, query: str, *, idempotency_key: str, source_paths: Sequence[str],
        logical_time: int, parameters: Sequence[Any] = (), deterministic: bool = False,
    ) -> DuckDBQueryResult:
        if deterministic is not True:
            raise DuckDBSessionError(
                "deterministic=True is required; caller must exclude volatile functions and side-effecting UDFs"
            )
        if not isinstance(query, str) or not query.strip():
            raise DuckDBSessionError("query must be a non-empty SQL string")
        if not isinstance(source_paths, (list, tuple)) or not source_paths:
            raise DuckDBSessionError("source_paths must name the query's exact source dependencies")
        if any(not isinstance(path, str) or not path for path in source_paths):
            raise DuckDBSessionError("source paths must be non-empty strings")
        paths = tuple(sorted(set(source_paths)))
        if len(paths) != len(source_paths):
            raise DuckDBSessionError("source_paths must not contain duplicates")
        if not isinstance(parameters, (list, tuple)):
            raise DuckDBSessionError("parameters must be a list or tuple")
        intent = {
            "query": query,
            "parameters": [_pack_value(value) for value in parameters],
            "source_paths": list(paths),
        }
        intent_digest = digest("filevisor.duckdb-query-intent.v1", intent)
        op_id = operation_identity(self.namespace, idempotency_key)

        # A committed result is a durable semantic fact. Replaying it does not
        # require the old source, a live DuckDB connection, or current validators.
        existing = self.ledger.get_state(op_id)
        if existing is not None and existing.status in ("committed", "published"):
            if existing.descriptor.get("intent_digest") != intent_digest:
                raise OperationLedgerError("idempotency key reused for a different query intent")
            raw_pins = existing.descriptor.get("source_pins", [])
            return DuckDBQueryResult(
                op_id, existing.status, self.ledger.read_committed_result(op_id), True,
                tuple(dict(item) for item in raw_pins),
            )

        if self.connection is None:
            raise DuckDBSessionError("a DuckDB connection is required for uncommitted work")
        self._validate_select(query)
        if not hasattr(self.filesystem, "revision_pins"):
            raise DuckDBSessionError("filesystem does not expose revision-bound source pins")
        observation_start = len(getattr(self.filesystem, "observations", ()))
        observation_use_start = len(getattr(self.filesystem, "observation_uses", ()))
        pins = self.filesystem.revision_pins(paths)
        backend = self.backend_fingerprint()
        descriptor = {
            "kind": "duckdb.deterministic-select.v1",
            "intent": intent,
            "intent_digest": intent_digest,
            "backend_fingerprint": backend,
            "source_pins": [_source_pin_dict(pin) for pin in pins],
            "filesystem_schema": "filevisor.duckdb-filesystem.v1",
        }
        prepared = self.ledger.prepare(
            self.namespace, idempotency_key, descriptor, logical_time=logical_time
        )
        try:
            cursor = (
                self.connection.execute(query, list(parameters))
                if parameters else self.connection.execute(query)
            )
            description = cursor.description or ()
            columns = [str(item[0]) for item in description]
            rows = cursor.fetchall()
            result_bytes = _pack_result(columns, rows)
            manifest = self.filesystem.to_dict()
            receipts = manifest.get("observations", [])[observation_start:]
            observed_data = getattr(self.filesystem, "observation_data", [])[observation_start:]
            if len(receipts) != len(observed_data):
                raise DuckDBSessionError(
                    "filesystem observation receipts and payload windows are not aligned"
                )
            observation_ledger = ObservationLedger(
                self.ledger.journal, self.ledger.artifacts
            )
            for raw_receipt, data in zip(receipts, observed_data):
                receipt = ObservationReceipt(**dict(raw_receipt))
                observation_ledger.record(
                    receipt,
                    logical_time=logical_time,
                    data=data,
                    retain=self.retain_observations,
                    operation_id=prepared.operation_id,
                )
            reused = getattr(self.filesystem, "observation_uses", [])[observation_use_start:]
            for use in reused:
                self.ledger.journal.append(logical_time, {
                    "kind": "duckdb.observation.reused",
                    "operation_id": prepared.operation_id,
                    "use": dict(use),
                })
        except Exception:
            # PREPARED remains durable. A retry must revalidate the same pins.
            raise
        committed = self.ledger.commit(
            prepared.operation_id, result_bytes, logical_time=logical_time
        )
        return DuckDBQueryResult(
            committed.operation_id, committed.status, result_bytes, False,
            tuple(_source_pin_dict(pin) for pin in pins),
        )

    def acknowledge(self, result: DuckDBQueryResult, *, logical_time: int) -> OperationState:
        if not isinstance(result, DuckDBQueryResult):
            raise TypeError("result must be DuckDBQueryResult")
        return self.ledger.publish(result.operation_id, logical_time=logical_time)


__all__ = ["DuckDBSessionError", "DuckDBQueryResult", "DuckDBQuerySession"]
