"""Idempotent commit ledger for deterministic operations.

The ledger records operation authority and the caller's delivery acknowledgement
separately. It never executes an operation during recovery; a committed result
can be retried against a sink using operation_id as its stable idempotency key.
The sink must deduplicate retries for at-most-once effects; FileVisor does not
promise exactly-once delivery to arbitrary external systems.
"""
from __future__ import annotations
from dataclasses import dataclass
import re
from typing import Any, Mapping
from .artifacts import ArtifactRef, ArtifactStore
from .contracts import digest
from .journal import JournalReader, JournalWriter

_HEX = re.compile(r"[0-9a-f]{64}\Z")
_PREPARED = "operation.prepared"
_COMMITTED = "operation.committed"
_PUBLISHED = "operation.published"

class OperationLedgerError(ValueError):
    """Invalid operation identity, transition, or recovered history."""

class OperationResultUnavailable(OperationLedgerError):
    """A committed result artifact is missing or corrupt."""

def operation_identity(namespace: str, idempotency_key: str) -> str:
    if not isinstance(namespace,str) or not namespace or len(namespace)>128:
        raise ValueError("namespace must be a non-empty string of at most 128 characters")
    if not isinstance(idempotency_key,str) or not idempotency_key or len(idempotency_key)>512:
        raise ValueError("idempotency_key must be a non-empty string of at most 512 characters")
    return digest("filevisor.operation-id.v1",{"namespace":namespace,"key":idempotency_key})

@dataclass(frozen=True)
class OperationState:
    operation_id: str
    descriptor_digest: str
    descriptor: Mapping[str,Any]
    status: str
    result: ArtifactRef | None = None

class OperationLedger:
    """Append-only prepared/committed/published state machine for pure operations."""
    def __init__(self,journal:JournalWriter,artifacts:ArtifactStore):
        if not isinstance(journal,JournalWriter): raise TypeError("journal must be JournalWriter")
        if not isinstance(artifacts,ArtifactStore): raise TypeError("artifacts must be ArtifactStore")
        self.journal=journal
        self.artifacts=artifacts
        self._states:dict[str,OperationState]={}

    def get_state(self, operation_id: str) -> OperationState | None:
        """Return the known state for an exact operation identity, if present."""
        if not isinstance(operation_id, str) or not _HEX.fullmatch(operation_id):
            raise ValueError("operation_id must be a SHA-256 identity")
        return self._states.get(operation_id)

    def prepare(self,namespace,idempotency_key,descriptor,*,logical_time:int)->OperationState:
        with self.journal._lock:
            return self._prepare_locked(namespace,idempotency_key,descriptor,logical_time=logical_time)

    def _prepare_locked(self,namespace,idempotency_key,descriptor,*,logical_time:int)->OperationState:
        op_id=operation_identity(namespace,idempotency_key)
        if not isinstance(descriptor,Mapping): raise TypeError("descriptor must be a mapping")
        try:
            body=dict(descriptor)
            descriptor_digest=digest("filevisor.operation-descriptor.v1",body)
        except (TypeError,ValueError) as exc: raise OperationLedgerError("descriptor is not canonical JSON") from exc
        if type(logical_time) is not int or logical_time<0: raise ValueError("logical_time must be non-negative")
        existing=self._states.get(op_id)
        if existing is not None:
            if existing.descriptor_digest!=descriptor_digest:
                raise OperationLedgerError("idempotency key reused for a different operation")
            return existing
        state=OperationState(op_id,descriptor_digest,body,"prepared")
        self.journal.append(logical_time,{"kind":_PREPARED,"operation_id":op_id,
            "descriptor_digest":descriptor_digest,"descriptor":body})
        self._states[op_id]=state
        return state

    def commit(self,operation_id:str,result:bytes,*,logical_time:int)->OperationState:
        with self.journal._lock:
            return self._commit_locked(operation_id,result,logical_time=logical_time)

    def _commit_locked(self,operation_id:str,result:bytes,*,logical_time:int)->OperationState:
        if not isinstance(operation_id,str) or not _HEX.fullmatch(operation_id):
            raise ValueError("operation_id must be a SHA-256 identity")
        if not isinstance(result,bytes): raise TypeError("operation result must be bytes")
        if type(logical_time) is not int or logical_time<0: raise ValueError("logical_time must be non-negative")
        state=self._states.get(operation_id)
        if state is None: raise OperationLedgerError("operation must be prepared before commit")
        if state.status in ("committed","published"):
            if state.result is None or self.artifacts.get(state.result)!=result:
                raise OperationLedgerError("committed operation cannot be assigned a different result")
            return state
        ref=self.artifacts.put(result)
        self.journal.append(logical_time,{"kind":_COMMITTED,"operation_id":operation_id,
            "result":ref.to_dict()})
        committed=OperationState(state.operation_id,state.descriptor_digest,state.descriptor,"committed",ref)
        self._states[operation_id]=committed
        return committed

    def publish(self,operation_id:str,*,logical_time:int)->OperationState:
        """Record delivery acknowledgement after the external sink accepts the result.

        Callers should first read_committed_result and deliver it using operation_id
        as the sink's stable idempotency key. If the process dies after sink delivery
        but before this journal event, pending_publications() will return the operation
        again. Only an idempotent/deduplicating sink can make that retry safe.
        """
        with self.journal._lock:
            return self._publish_locked(operation_id,logical_time=logical_time)

    def _publish_locked(self,operation_id:str,*,logical_time:int)->OperationState:
        if type(logical_time) is not int or logical_time<0: raise ValueError("logical_time must be non-negative")
        state=self._states.get(operation_id)
        if state is None or state.status=="prepared":
            raise OperationLedgerError("only a committed operation can be published")
        if state.status=="published": return state
        self.journal.append(logical_time,{"kind":_PUBLISHED,"operation_id":operation_id,
            "result_digest":state.result.sha256})
        published=OperationState(state.operation_id,state.descriptor_digest,state.descriptor,"published",state.result)
        self._states[operation_id]=published
        return published

    def read_committed_result(self,operation_id:str)->bytes:
        state=self._states.get(operation_id)
        if state is None or state.status not in ("committed","published") or state.result is None:
            raise OperationLedgerError("operation has no committed result")
        try: return self.artifacts.get(state.result)
        except Exception as exc: raise OperationResultUnavailable("committed result artifact is unavailable") from exc

    def pending_publications(self)->tuple[OperationState,...]:
        """Return committed results whose delivery acknowledgement is not journaled.

        Repeated delivery attempts are expected after crashes. Use operation_id
        as a stable sink idempotency key; this method cannot make an arbitrary
        external side effect exactly once.
        """
        with self.journal._lock:
            return tuple(s for s in self._states.values() if s.status=="committed")

    def projection(self)->tuple[dict[str,Any],...]:
        """Return canonical operation state at the current ledger cut."""
        import json
        with self.journal._lock:
            values=[]
            for state in sorted(self._states.values(),key=lambda item:item.operation_id):
                values.append({"operation_id":state.operation_id,
                    "descriptor_digest":state.descriptor_digest,"descriptor":state.descriptor,
                    "status":state.status,"result":state.result.to_dict() if state.result else None})
            return tuple(json.loads(json.dumps(value,sort_keys=True,separators=(",",":"))) for value in values)

    @classmethod
    def recover(cls,reader:JournalReader,journal:JournalWriter,artifacts:ArtifactStore):
        """Reconstruct ledger state from verified events; never invoke operations."""
        if not isinstance(reader,JournalReader): raise TypeError("reader must be JournalReader")
        reader.verify()
        ledger=cls(journal,artifacts)
        for frame in reader.frames():
            payload=frame.payload
            kind=payload.get("kind")
            if kind not in (_PREPARED,_COMMITTED,_PUBLISHED): continue
            op_id=payload.get("operation_id")
            if not isinstance(op_id,str) or not _HEX.fullmatch(op_id):
                raise OperationLedgerError("journal contains invalid operation identity")
            state=ledger._states.get(op_id)
            if kind==_PREPARED:
                if set(payload)!={"kind","operation_id","descriptor_digest","descriptor"}:
                    raise OperationLedgerError("prepared event schema mismatch")
                descriptor=payload["descriptor"]
                if not isinstance(descriptor,Mapping): raise OperationLedgerError("prepared descriptor invalid")
                calculated=digest("filevisor.operation-descriptor.v1",dict(descriptor))
                if calculated!=payload["descriptor_digest"]: raise OperationLedgerError("prepared descriptor digest mismatch")
                if state is not None:
                    if state.descriptor_digest!=calculated: raise OperationLedgerError("conflicting prepare events")
                    continue
                ledger._states[op_id]=OperationState(op_id,calculated,dict(descriptor),"prepared")
            elif kind==_COMMITTED:
                if set(payload)!={"kind","operation_id","result"} or state is None:
                    raise OperationLedgerError("commit without a valid prepare")
                ref=ArtifactRef.from_dict(payload["result"])
                if state.status!="prepared": raise OperationLedgerError("duplicate or out-of-order commit")
                ledger._states[op_id]=OperationState(op_id,state.descriptor_digest,state.descriptor,"committed",ref)
            else:
                if set(payload)!={"kind","operation_id","result_digest"} or state is None or state.status!="committed":
                    raise OperationLedgerError("publish without exactly one commit")
                if state.result.sha256!=payload["result_digest"]:
                    raise OperationLedgerError("published result identity mismatch")
                ledger._states[op_id]=OperationState(op_id,state.descriptor_digest,state.descriptor,"published",state.result)
        return ledger

__all__=["OperationLedgerError","OperationResultUnavailable","OperationState","OperationLedger","operation_identity"]
