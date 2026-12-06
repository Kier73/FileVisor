"""Portable, evidence-bound interpreter session checkpoints."""
from __future__ import annotations
from dataclasses import dataclass
import re
from typing import Any, Mapping, Sequence
from .artifacts import ArtifactRef, ArtifactStore, ArtifactStoreError
from .contracts import RevisionPin, digest
from .journal import JournalCheckpoint

_SCHEMA = "filevisor.session-checkpoint.v1"
_HEX = re.compile(r"[0-9a-f]{64}\Z")

class SessionCheckpointError(ValueError):
    """Invalid, incompatible, or unverifiable session checkpoint."""

def _pin_dict(pin):
    return {"source_id":pin.source_id,"revision_id":pin.revision_id,"strength":pin.strength,
            "etag":pin.etag,"last_modified":pin.last_modified,"size":pin.size}

def _pin_from_dict(value):
    fields={"source_id","revision_id","strength","etag","last_modified","size"}
    if not isinstance(value,Mapping) or set(value)!=fields:
        raise SessionCheckpointError("source pin schema mismatch")
    try: return RevisionPin(**dict(value))
    except (TypeError,ValueError) as exc: raise SessionCheckpointError("invalid source pin") from exc

@dataclass(frozen=True)
class SessionCheckpoint:
    session_id: str
    interpreter: str
    backend_fingerprint: str
    journal: JournalCheckpoint
    snapshot: ArtifactRef
    source_pins: tuple[RevisionPin,...]
    cursors: Mapping[str,Any]
    logical_time: int
    checkpoint_digest: str = ""

    def __post_init__(self):
        if not isinstance(self.session_id,str) or not self.session_id or len(self.session_id)>256:
            raise SessionCheckpointError("invalid session_id")
        if not isinstance(self.interpreter,str) or not self.interpreter or len(self.interpreter)>128:
            raise SessionCheckpointError("invalid interpreter identifier")
        if not isinstance(self.backend_fingerprint,str) or not _HEX.fullmatch(self.backend_fingerprint):
            raise SessionCheckpointError("backend fingerprint must be SHA-256")
        if not isinstance(self.journal,JournalCheckpoint) or not isinstance(self.snapshot,ArtifactRef):
            raise SessionCheckpointError("journal and snapshot references are required")
        if type(self.logical_time) is not int or self.logical_time<0:
            raise SessionCheckpointError("logical_time must be non-negative")
        if not isinstance(self.source_pins,tuple) or any(not isinstance(p,RevisionPin) for p in self.source_pins):
            raise SessionCheckpointError("source_pins must be a tuple of RevisionPin values")
        ids=[p.source_id for p in self.source_pins]
        if len(ids)!=len(set(ids)): raise SessionCheckpointError("duplicate source pins")
        for p in self.source_pins:
            if (not isinstance(p.source_id,str) or not _HEX.fullmatch(p.source_id)
                or not isinstance(p.revision_id,str) or not _HEX.fullmatch(p.revision_id)
                or p.strength not in ("strong","weak","unknown")
                or (p.size is not None and (type(p.size) is not int or p.size<0))):
                raise SessionCheckpointError("invalid source revision pin")
        if not isinstance(self.cursors,Mapping): raise SessionCheckpointError("cursors must be a mapping")
        try: expected=digest("filevisor.session-checkpoint.v1",self._body())
        except (TypeError,ValueError) as exc: raise SessionCheckpointError("non-canonical cursor state") from exc
        if self.checkpoint_digest=="":
            object.__setattr__(self,"checkpoint_digest",expected)
        elif not isinstance(self.checkpoint_digest,str) or not _HEX.fullmatch(self.checkpoint_digest) or self.checkpoint_digest!=expected:
            raise SessionCheckpointError("checkpoint digest mismatch")

    def _body(self):
        return {"schema":_SCHEMA,"session_id":self.session_id,"interpreter":self.interpreter,
                "backend_fingerprint":self.backend_fingerprint,"journal":self.journal.to_dict(),
                "snapshot":self.snapshot.to_dict(),
                "source_pins":[_pin_dict(p) for p in sorted(self.source_pins,key=lambda p:p.source_id)],
                "cursors":dict(self.cursors),"logical_time":self.logical_time}

    def verify(self):
        try: return self.checkpoint_digest==digest("filevisor.session-checkpoint.v1",self._body())
        except (TypeError,ValueError): return False

    def to_dict(self):
        if not self.verify(): raise SessionCheckpointError("checkpoint failed verification")
        return {**self._body(),"checkpoint_digest":self.checkpoint_digest}

    @classmethod
    def from_dict(cls,value):
        fields={"schema","session_id","interpreter","backend_fingerprint","journal","snapshot",
                "source_pins","cursors","logical_time","checkpoint_digest"}
        if not isinstance(value,Mapping) or set(value)!=fields or value["schema"]!=_SCHEMA:
            raise SessionCheckpointError("checkpoint schema mismatch")
        try:
            pins=value["source_pins"]
            if not isinstance(pins,list): raise SessionCheckpointError("source_pins must be a list")
            return cls(value["session_id"],value["interpreter"],value["backend_fingerprint"],
                       JournalCheckpoint.from_dict(value["journal"]),
                       ArtifactRef.from_dict(value["snapshot"]),
                       tuple(_pin_from_dict(p) for p in pins),value["cursors"],
                       value["logical_time"],value["checkpoint_digest"])
        except (TypeError,ValueError,KeyError) as exc:
            if isinstance(exc,SessionCheckpointError): raise
            raise SessionCheckpointError("invalid checkpoint") from exc

class SessionCheckpointStore:
    """Capture and validate snapshots; never deserialize or execute interpreter state."""
    def __init__(self,artifacts):
        if not isinstance(artifacts,ArtifactStore): raise TypeError("artifacts must be ArtifactStore")
        self.artifacts=artifacts

    def capture(self,*,session_id,interpreter,backend_fingerprint,journal,snapshot,
                source_pins:Sequence[RevisionPin],cursors:Mapping[str,Any],logical_time):
        if not isinstance(snapshot,bytes): raise TypeError("snapshot must be bytes")
        if not isinstance(journal,JournalCheckpoint): raise TypeError("journal must be JournalCheckpoint")
        pins=tuple(source_pins)
        provisional=SessionCheckpoint(session_id,interpreter,backend_fingerprint,journal,
            ArtifactRef("0"*64,0),pins,cursors,logical_time)
        ref=self.artifacts.put(snapshot)
        return SessionCheckpoint(provisional.session_id,provisional.interpreter,
            provisional.backend_fingerprint,provisional.journal,ref,provisional.source_pins,
            provisional.cursors,provisional.logical_time)

    def restore_snapshot(self,checkpoint,*,backend_fingerprint,current_source_pins,
                         allow_weak_revisions=False):
        """Return bytes only after caller-supplied, freshly revalidated pins match."""
        if not isinstance(checkpoint,SessionCheckpoint) or not checkpoint.verify():
            raise SessionCheckpointError("checkpoint failed verification")
        if backend_fingerprint!=checkpoint.backend_fingerprint:
            raise SessionCheckpointError("backend fingerprint changed")
        if type(allow_weak_revisions) is not bool: raise TypeError("allow_weak_revisions must be Boolean")
        current=tuple(current_source_pins)
        if any(not isinstance(p,RevisionPin) for p in current): raise TypeError("current pins must be RevisionPin values")
        expected={p.source_id:p for p in checkpoint.source_pins}
        supplied={p.source_id:p for p in current}
        if len(supplied)!=len(current) or set(supplied)!=set(expected):
            raise SessionCheckpointError("source dependency set changed")
        for sid,old in expected.items():
            new=supplied[sid]
            if new.revision_id!=old.revision_id: raise SessionCheckpointError("source revision changed")
            if new.strength!=old.strength: raise SessionCheckpointError("revision strength changed")
            if old.strength=="unknown": raise SessionCheckpointError("unknown revision cannot authorize restore")
            if old.strength=="weak" and not allow_weak_revisions: raise SessionCheckpointError("weak revision needs explicit permission")
            if new.size!=old.size: raise SessionCheckpointError("source size changed")
            if old.strength=="strong" and new.etag!=old.etag: raise SessionCheckpointError("strong ETag changed")
        try: return self.artifacts.get(checkpoint.snapshot)
        except ArtifactStoreError as exc: raise SessionCheckpointError("snapshot missing or corrupt") from exc

__all__=["SessionCheckpointError","SessionCheckpoint","SessionCheckpointStore"]
