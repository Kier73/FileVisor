"""Subprocess fixture for FileVisor's committed-before-publication crash cut."""
from __future__ import annotations
import json
import os
from pathlib import Path
import sys
import time

from filevisor.artifacts import ArtifactStore, ObservationLedger, iter_observation_records
from filevisor.contracts import ObservationReceipt, RevisionPin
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



def durable_json(path: Path, value):
    durable_text(path, json.dumps(value, sort_keys=True, separators=(",", ":")))


def prepare_only():
    """Persist PREPARED and its exact journal cut, then wait to be hard-killed."""
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter(DATA, INDEX)
    ledger = OperationLedger(writer, artifacts)
    operation = ledger.prepare(
        "crash-test-prepared",
        "request-prepared-84",
        {"kind": "pure-test-operation", "input": 84},
        logical_time=1,
    )
    checkpoint = writer.checkpoint()
    durable_json(ROOT / "prepared.json", {
        "operation_id": operation.operation_id,
        "checkpoint": checkpoint.to_dict(),
    })
    durable_text(ROOT / "prepared.marker", operation.operation_id)
    while True:
        time.sleep(1)


def retry_prepared():
    """Recover PREPARED in a fresh process and enter the backend exactly once."""
    prepared = json.loads((ROOT / "prepared.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, prepared["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
        operation_id = prepared["operation_id"]
        state = ledger.get_state(operation_id)
        if state is None or state.status != "prepared":
            raise RuntimeError("recovered operation is not in PREPARED state")
        operation = ledger.prepare(
            "crash-test-prepared",
            "request-prepared-84",
            {"kind": "pure-test-operation", "input": 84},
            logical_time=2,
        )
        if operation.operation_id != operation_id or operation.status != "prepared":
            raise RuntimeError("idempotent prepared operation identity changed")

        calls_path = ROOT / "backend.calls"
        count = int(calls_path.read_text(encoding="utf-8")) if calls_path.exists() else 0
        durable_text(calls_path, str(count + 1))
        ledger.commit(operation_id, b"answer=84", logical_time=3)
        ledger.publish(operation_id, logical_time=4)
        checkpoint = writer.checkpoint()
        durable_json(ROOT / "published.json", {
            "operation_id": operation_id,
            "checkpoint": checkpoint.to_dict(),
        })
        durable_text(ROOT / "restored.result", "answer=84")
    finally:
        writer.close()


def inspect_published():
    """A third process verifies PUBLISHED and reads the stable committed result."""
    published = json.loads((ROOT / "published.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, published["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
        operation = ledger.get_state(published["operation_id"])
        if operation is None or operation.status != "published":
            raise RuntimeError("fresh process did not recover PUBLISHED state")
        if ledger.read_committed_result(operation.operation_id) != b"answer=84":
            raise RuntimeError("published result artifact changed")
        if (ROOT / "backend.calls").read_text(encoding="utf-8") != "1":
            raise RuntimeError("published result caused unexpected backend re-entry")
        durable_text(ROOT / "published.inspected", operation.operation_id)
    finally:
        writer.close()



OBSERVED_BYTES = b"answer=84"
OBSERVED_SOURCE = "a" * 64
OBSERVED_REVISION = "b" * 64
OBSERVED_PATH = "dataset.bin"
OBSERVED_START = 3
OBSERVED_TOTAL = 20


def prepare_observed():
    """Persist a retained observation linked to PREPARED, then wait to be killed."""
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter(DATA, INDEX)
    ledger = OperationLedger(writer, artifacts)
    operation = ledger.prepare(
        "crash-test-observation",
        "request-observed-84",
        {"kind": "pure-test-operation", "input": 84, "source": OBSERVED_PATH},
        logical_time=1,
    )
    receipt = ObservationReceipt.create(
        source_id=OBSERVED_SOURCE,
        revision_id=OBSERVED_REVISION,
        locator={
            "path": OBSERVED_PATH,
            "start": OBSERVED_START,
            "end": OBSERVED_START + len(OBSERVED_BYTES) - 1,
            "total_length": OBSERVED_TOTAL,
        },
        result_digest=__import__("hashlib").sha256(OBSERVED_BYTES).hexdigest(),
        epistemic_status="exact",
        evidence_scope="verified-range",
        resources={"bytes_read": len(OBSERVED_BYTES), "requests": 1},
        revision_strength="strong",
    )
    record = ObservationLedger(writer, artifacts).record(
        receipt,
        logical_time=2,
        data=OBSERVED_BYTES,
        retain=True,
        operation_id=operation.operation_id,
    )
    checkpoint = writer.checkpoint()
    durable_json(ROOT / "observed-prepared.json", {
        "operation_id": operation.operation_id,
        "record_digest": record.record_digest,
        "checkpoint": checkpoint.to_dict(),
    })
    durable_text(ROOT / "observed-prepared.marker", record.record_digest)
    while True:
        time.sleep(1)


def resume_observed():
    """Recover PREPARED plus its exact retained evidence before committing."""
    metadata = json.loads((ROOT / "observed-prepared.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, metadata["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
            records = list(iter_observation_records(reader))
            frames = list(reader.frames())
        operation_id = metadata["operation_id"]
        state = ledger.get_state(operation_id)
        if state is None or state.status != "prepared":
            raise RuntimeError("operation must remain PREPARED after observation-only crash")
        matching = [record for record in records if record.record_digest == metadata["record_digest"]]
        if len(matching) != 1:
            raise RuntimeError("retained observation receipt was not recovered exactly once")
        observation_events = [
            frame.payload for frame in frames
            if frame.payload.get("kind") == "observation.recorded"
            and frame.payload.get("record", {}).get("record_digest") == metadata["record_digest"]
        ]
        if len(observation_events) != 1 or observation_events[0].get("operation_id") != operation_id:
            raise RuntimeError("observation-to-operation provenance was not preserved")

        # This fixture pin stands for a fresh source revalidation result. The
        # test does not claim to perform a network request during restoration.
        current_revision = RevisionPin(
            OBSERVED_SOURCE, OBSERVED_REVISION, "strong", size=OBSERVED_TOTAL
        )
        recovered_bytes, used = ObservationLedger.read_covered_range(
            records,
            artifacts,
            path=OBSERVED_PATH,
            start=OBSERVED_START,
            length=len(OBSERVED_BYTES),
            current_revision=current_revision,
        )
        if recovered_bytes != OBSERVED_BYTES or metadata["record_digest"] not in used:
            raise RuntimeError("retained evidence did not resolve against the current revision")

        operation = ledger.prepare(
            "crash-test-observation",
            "request-observed-84",
            {"kind": "pure-test-operation", "input": 84, "source": OBSERVED_PATH},
            logical_time=3,
        )
        if operation.operation_id != operation_id or operation.status != "prepared":
            raise RuntimeError("operation identity changed across observation recovery")
        calls_path = ROOT / "backend.calls"
        count = int(calls_path.read_text(encoding="utf-8")) if calls_path.exists() else 0
        durable_text(calls_path, str(count + 1))
        ledger.commit(operation_id, recovered_bytes, logical_time=4)
        ledger.publish(operation_id, logical_time=5)
        checkpoint = writer.checkpoint()
        durable_json(ROOT / "published.json", {
            "operation_id": operation_id,
            "checkpoint": checkpoint.to_dict(),
        })
        durable_text(ROOT / "restored.result", recovered_bytes.decode("ascii"))
    finally:
        writer.close()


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
        raise SystemExit(
            "usage: worker.py prepare|restore|prepare-only|retry-prepared|inspect-published|prepare-observed|resume-observed ROOT"
        )
    modes = {
        "prepare": prepare,
        "restore": restore,
        "prepare-only": prepare_only,
        "retry-prepared": retry_prepared,
        "inspect-published": inspect_published,
        "prepare-observed": prepare_observed,
        "resume-observed": resume_observed,
    }
    try:
        modes[sys.argv[1]]()
    except KeyError as exc:
        raise SystemExit("unknown mode") from exc
