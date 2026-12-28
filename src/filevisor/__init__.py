"""FileVisor: bounded observation of remote information sources."""
from .contracts import (
    FileVisorError, ObservationEvent, ObservationReceipt, PolicyError, TransportError,
    ProtocolError, RangeNotSatisfiable, RangeNotSupported, RangeObservation,
    ResourceBudget, RevisionPin, SourceChangedError, SourceDescriptor,
)
from .http_range import RemoteHTTPSource, ResolvedRemoteURL, resolve_public_https_redirects
from .writable import LocalFileCASAddressSpace, WriteConflictError, WriteReplayError
from .journal import JournalCheckpoint, JournalError, JournalFrame, JournalReader, JournalWriter
from .observer import observe_range
from .artifacts import (
    ArtifactStoreError, ArtifactMissingError, ArtifactIntegrityError,
    ArtifactQuotaExceeded, ArtifactNotRetained, ArtifactRef, ArtifactGCReport, ArtifactStore,
    ObservationRecord, ObservationLedger, ObservationReuseError, iter_observation_records,
)
from .sessions import SessionCheckpointError, SessionCheckpoint, SessionCheckpointStore
from .operations import (
    OperationLedgerError, OperationResultUnavailable, OperationState,
    OperationLedger, operation_identity,
)
from .recovery import (RecoveryEnvelopeError, RecoveryObstruction, RecoveryEnvelope, classify_recovery_obstruction)
from .lineage import (
    RecoveryLineageError, RecoveryLineageConflict, RecoveryLineageHead,
    RecoveryLineageAuthority, SQLiteRecoveryLineageAuthority, RecoveryLineage,
)
from .runtime import (
    ExternalSpaceMount, FileVisorRuntime, LocalFileRangeSource,
    RuntimeResumeReceipt, VirtualResourceHandle,
)
from .server import LocalPDFRangeServer

__all__ = [
    "FileVisorError","ObservationEvent","ObservationReceipt","PolicyError","TransportError",
    "ProtocolError","RangeNotSatisfiable","RangeNotSupported","RangeObservation","RemoteHTTPSource","ResolvedRemoteURL","resolve_public_https_redirects", "LocalFileCASAddressSpace", "WriteConflictError", "WriteReplayError",
    "ResourceBudget","RevisionPin","SourceChangedError","SourceDescriptor","observe_range",
    "LocalPDFRangeServer","JournalCheckpoint","JournalError","JournalFrame","JournalReader",
    "JournalWriter","ArtifactStoreError","ArtifactMissingError","ArtifactIntegrityError",
    "ArtifactQuotaExceeded","ArtifactNotRetained","ArtifactRef","ArtifactGCReport","ArtifactStore",
    "ObservationRecord","ObservationLedger","ObservationReuseError","iter_observation_records",
    "SessionCheckpointError","SessionCheckpoint","SessionCheckpointStore","OperationLedgerError",
    "OperationResultUnavailable","OperationState","OperationLedger","operation_identity",
    "RecoveryEnvelopeError","RecoveryObstruction","RecoveryEnvelope","classify_recovery_obstruction",
    "RecoveryLineageError","RecoveryLineageConflict","RecoveryLineageHead",
    "RecoveryLineageAuthority","SQLiteRecoveryLineageAuthority","RecoveryLineage",
    "ExternalSpaceMount","FileVisorRuntime","LocalFileRangeSource",
    "RuntimeResumeReceipt","VirtualResourceHandle", "LocalFileCASAddressSpace", "WriteConflictError", "WriteReplayError",
]
