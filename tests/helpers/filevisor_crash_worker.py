"""Subprocess fixture for FileVisor's committed-before-publication crash cut."""
from __future__ import annotations
import json
import os
from pathlib import Path
import sys
import time

from filevisor.artifacts import ArtifactMissingError, ArtifactRef, ArtifactStore, ObservationLedger, iter_observation_records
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



def durable_bytes(path: Path, value: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(value)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    try:
        descriptor = os.open(str(path.parent), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except OSError:
        pass


def deliver_to_idempotent_file_sink(operation_id: str, result: bytes):
    """Use operation_id as the stable sink key; same bytes are a safe retry."""
    target = ROOT / "deliveries" / f"{operation_id}.result"
    attempts_path = ROOT / "delivery.attempts"
    attempts = int(attempts_path.read_text(encoding="utf-8")) if attempts_path.exists() else 0
    durable_text(attempts_path, str(attempts + 1))
    if target.exists():
        if target.read_bytes() != result:
            raise RuntimeError("idempotency key was reused with different sink bytes")
    else:
        durable_bytes(target, result)
    return target


def prepare_delivery():
    """Commit a result and checkpoint it before any sink delivery."""
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter(DATA, INDEX)
    ledger = OperationLedger(writer, artifacts)
    operation = ledger.prepare(
        "crash-test-delivery",
        "delivery-request-42",
        {"kind": "pure-test-operation", "input": 42},
        logical_time=1,
    )
    durable_text(ROOT / "delivery.backend.calls", "1")
    ledger.commit(operation.operation_id, b"answer=42", logical_time=2)
    checkpoint = writer.checkpoint()
    durable_json(ROOT / "delivery-committed.json", {
        "operation_id": operation.operation_id,
        "checkpoint": checkpoint.to_dict(),
    })
    durable_text(ROOT / "delivery.prepared.marker", operation.operation_id)
    while True:
        time.sleep(1)


def deliver_then_wait():
    """Deliver the committed result, then die before journaling PUBLISHED."""
    metadata = json.loads((ROOT / "delivery-committed.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, metadata["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
        operation_id = metadata["operation_id"]
        state = ledger.get_state(operation_id)
        if state is None or state.status != "committed":
            raise RuntimeError("delivery retry cut did not recover COMMITTED state")
        result = ledger.read_committed_result(operation_id)
        target = deliver_to_idempotent_file_sink(operation_id, result)
        durable_text(ROOT / "delivery.sink.marker", str(target))
        while True:
            time.sleep(1)
    finally:
        writer.close()


def acknowledge_delivery():
    """Retry the same stable sink write, then journal the delivery acknowledgement."""
    metadata = json.loads((ROOT / "delivery-committed.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, metadata["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
        operation_id = metadata["operation_id"]
        state = ledger.get_state(operation_id)
        if state is None or state.status != "committed":
            raise RuntimeError("retry must remain pending until PUBLISHED is journaled")
        result = ledger.read_committed_result(operation_id)
        target = deliver_to_idempotent_file_sink(operation_id, result)
        if target.read_bytes() != result:
            raise RuntimeError("sink did not retain the committed result")
        published = ledger.publish(operation_id, logical_time=3)
        if published.status != "published":
            raise RuntimeError("delivery acknowledgement was not recorded")
        checkpoint = writer.checkpoint()
        durable_json(ROOT / "delivery-published.json", {
            "operation_id": operation_id,
            "checkpoint": checkpoint.to_dict(),
        })
        durable_text(ROOT / "delivery.ack.marker", operation_id)
    finally:
        writer.close()


def inspect_delivery():
    """A new process proves PUBLISHED and the idempotent sink agree."""
    metadata = json.loads((ROOT / "delivery-published.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, metadata["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
        operation_id = metadata["operation_id"]
        state = ledger.get_state(operation_id)
        if state is None or state.status != "published":
            raise RuntimeError("PUBLISHED delivery state did not survive process restart")
        result = ledger.read_committed_result(operation_id)
        target = ROOT / "deliveries" / f"{operation_id}.result"
        if not target.is_file() or target.read_bytes() != result:
            raise RuntimeError("sink result differs from committed operation artifact")
        if (ROOT / "delivery.backend.calls").read_text(encoding="utf-8") != "1":
            raise RuntimeError("delivery retry re-entered the operation backend")
        if (ROOT / "delivery.attempts").read_text(encoding="utf-8") != "2":
            raise RuntimeError("expected one original and one retry delivery attempt")
        if len(list((ROOT / "deliveries").glob("*.result"))) != 1:
            raise RuntimeError("idempotent sink created duplicate result objects")
        durable_text(ROOT / "delivery.inspected", operation_id)
    finally:
        writer.close()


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
        durable_text(ROOT / "restored.result", "answer=84")
        ledger.publish(operation_id, logical_time=4)
        checkpoint = writer.checkpoint()
        durable_json(ROOT / "published.json", {
            "operation_id": operation_id,
            "checkpoint": checkpoint.to_dict(),
        })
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
        durable_text(ROOT / "restored.result", recovered_bytes.decode("ascii"))
        ledger.publish(operation_id, logical_time=5)
        checkpoint = writer.checkpoint()
        durable_json(ROOT / "published.json", {
            "operation_id": operation_id,
            "checkpoint": checkpoint.to_dict(),
        })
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
        durable_text(ROOT / "restored.result", result.decode("ascii"))
        ledger.publish(operation_id, logical_time=10)
    finally:
        writer.close()



ORPHAN_BYTES = b"published-before-journal-reference"


def prepare_orphan():
    """Publish a complete CAS object, then die before appending any reference."""
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter(DATA, INDEX)
    ledger = OperationLedger(writer, artifacts)
    operation = ledger.prepare(
        "crash-test-orphan",
        "orphan-request-42",
        {"kind": "pure-test-operation", "input": 42},
        logical_time=1,
    )
    ledger.commit(operation.operation_id, b"committed-result", logical_time=2)
    checkpoint = writer.checkpoint()
    orphan = artifacts.put(ORPHAN_BYTES)
    # The object is fsynced and content-addressed, but intentionally not
    # mentioned by the journal or by any checkpoint root.
    durable_json(ROOT / "orphan-cut.json", {
        "operation_id": operation.operation_id,
        "checkpoint": checkpoint.to_dict(),
        "orphan": orphan.to_dict(),
    })
    durable_text(ROOT / "orphan.marker", orphan.sha256)
    while True:
        time.sleep(1)


def recover_orphan():
    """Build a complete local root set and safely collect the post-rename orphan."""
    metadata = json.loads((ROOT / "orphan-cut.json").read_text(encoding="utf-8"))
    artifacts = ArtifactStore(ARTIFACTS)
    writer = JournalWriter.resume(DATA, INDEX, metadata["checkpoint"])
    try:
        with JournalReader(DATA, INDEX) as reader:
            ledger = OperationLedger.recover(reader, writer, artifacts)
        operation_id = metadata["operation_id"]
        committed = ledger.read_committed_result(operation_id)
        if committed != b"committed-result":
            raise RuntimeError("committed operation artifact did not survive the orphan cut")

        envelope = RecoveryEnvelope.capture(
            session_store=SessionCheckpointStore(artifacts),
            ledger=ledger,
            session_id="orphan-recovery",
            interpreter="test.pure",
            backend_fingerprint=BACKEND,
            snapshot=b"fresh-recovery-snapshot",
            source_pins=(),
            cursors={"phase": "orphan-sweep"},
            logical_time=2,
        )
        roots = envelope.referenced_artifacts()
        orphan = ArtifactRef.from_dict(metadata["orphan"])
        dry = artifacts.collect_unreferenced(roots)
        if dry.candidate_refs != (orphan,):
            raise RuntimeError("dry-run catalogue did not isolate the exact orphan object")
        report = artifacts.collect_unreferenced(
            roots,
            dry_run=False,
            catalog_complete=True,
            caller_asserts_quiescent=True,
        )
        if report.deleted_refs != (orphan,):
            raise RuntimeError("collector did not remove exactly the unreferenced object")
        for root in roots:
            artifacts.get(root)
        try:
            artifacts.get(orphan)
        except ArtifactMissingError:
            pass
        else:
            raise RuntimeError("orphan object remained after the authorized sweep")
        if ledger.read_committed_result(operation_id) != committed:
            raise RuntimeError("live committed result was removed by collection")
        durable_json(ROOT / "orphan.collection.json", {
            "operation_id": operation_id,
            "orphan": orphan.to_dict(),
            "referenced": [ref.to_dict() for ref in roots],
            "dry_run_candidates": [ref.to_dict() for ref in dry.candidate_refs],
            "deleted": [ref.to_dict() for ref in report.deleted_refs],
        })
        durable_text(ROOT / "orphan.recovered.marker", orphan.sha256)
    finally:
        writer.close()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(
            "usage: worker.py prepare|restore|prepare-only|retry-prepared|inspect-published|prepare-observed|resume-observed|prepare-delivery|deliver-then-wait|acknowledge-delivery|inspect-delivery|prepare-orphan|recover-orphan ROOT"
        )
    modes = {
        "prepare": prepare,
        "restore": restore,
        "prepare-only": prepare_only,
        "retry-prepared": retry_prepared,
        "inspect-published": inspect_published,
        "prepare-observed": prepare_observed,
        "resume-observed": resume_observed,
        "prepare-delivery": prepare_delivery,
        "deliver-then-wait": deliver_then_wait,
        "acknowledge-delivery": acknowledge_delivery,
        "inspect-delivery": inspect_delivery,
        "prepare-orphan": prepare_orphan,
        "recover-orphan": recover_orphan,
    }
    try:
        modes[sys.argv[1]]()
    except KeyError as exc:
        raise SystemExit("unknown mode") from exc
