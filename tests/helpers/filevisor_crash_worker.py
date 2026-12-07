"""Subprocess fixture for FileVisor's committed-before-publication crash cut."""
from __future__ import annotations
import json
import os
from pathlib import Path
import sys
import time

from filevisor.artifacts import ArtifactStore
from filevisor.journal import JournalReader, JournalWriter
from filevisor.operations import OperationLedger
from filevisor.recovery import RecoveryEnvelope
from filevisor.sessions import SessionCheckpointStore

ROOT = Path(sys.argv[2])
DATA, INDEX = ROOT / "events.fvjr", ROOT / "events.fvji"
ARTIFACTS = ROOT / "artifacts"
ENVELOPE, MARKER = ROOT / "recovery.json", ROOT / "durable.marker"
BACKEND = "d" * 64


def durable_text(path: Path, value: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        stream.write(value)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def prepare():
    artifacts = ArtifactStore(ARTIFACTS)
    sessions = SessionCheckpointStore(artifacts)
    writer = JournalWriter(DATA, INDEX)
    ledger = OperationLedger(writer, artifacts)
    operation = ledger.prepare("crash-test", "request-42",
        {"kind": "pure-test-operation", "input": 42}, logical_time=1)
    durable_text(ROOT / "backend.calls", "1")
    ledger.commit(operation.operation_id, b"answer=42", logical_time=2)
    envelope = RecoveryEnvelope.capture(
        session_store=sessions, ledger=ledger, session_id="subprocess-crash-test",
        interpreter="test.interpreter", backend_fingerprint=BACKEND,
        snapshot=b"opaque-interpreter-snapshot", source_pins=(),
        cursors={"result": 0}, logical_time=2,
    )
    temporary = ROOT / "recovery.json.tmp"
    durable_text(temporary, json.dumps(envelope.to_dict(), sort_keys=True, separators=(",", ":")))
    os.replace(temporary, ENVELOPE)
    try:
        descriptor = os.open(str(ROOT), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except OSError:
        pass
    durable_text(MARKER, envelope.envelope_digest)
    while True:
        time.sleep(1)


def restore():
    artifacts = ArtifactStore(ARTIFACTS)
    sessions = SessionCheckpointStore(artifacts)
    envelope = RecoveryEnvelope.from_dict(json.loads(ENVELOPE.read_text(encoding="utf-8")))
    writer = JournalWriter.resume(DATA, INDEX, envelope.session.journal)
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
            envelope.verify_against(reader, ledger)
        snapshot = sessions.restore_snapshot(
            envelope.session, backend_fingerprint=BACKEND, current_source_pins=())
        if snapshot != b"opaque-interpreter-snapshot":
            raise RuntimeError("interpreter snapshot mismatch")
        operation_id = envelope.operations[0]["operation_id"]
        result = ledger.read_committed_result(operation_id)
        if result != b"answer=42":
            raise RuntimeError("committed result mismatch")
        ledger.publish(operation_id, logical_time=10)
        durable_text(ROOT / "restored.result", result.decode("ascii"))
    finally:
        writer.close()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: worker.py prepare|restore ROOT")
    if sys.argv[1] == "prepare":
        prepare()
    elif sys.argv[1] == "restore":
        restore()
    else:
        raise SystemExit("unknown mode")
