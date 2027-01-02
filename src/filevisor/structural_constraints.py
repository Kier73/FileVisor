"""Source-bound composition of exact structural constraints.

This is an optional integration. It does not alter the core range-reading
contract and only accepts exact rational constraint coordinates.
"""
from __future__ import annotations

import os
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

try:
    from structural_evidence import analyze_constraints
except ModuleNotFoundError:
    _env_dir = os.environ.get("STRUCTURAL_EVIDENCE_DIR")
    _candidates = [Path(_env_dir)] if _env_dir else []
    _ws_root = Path(__file__).resolve().parents[3]
    _candidates.extend(
        (
            _ws_root / "In-Formation-Space-main" / "experiments" / "bsd-structural-transfer",
            _ws_root / "In-Formation-Space" / "experiments" / "bsd-structural-transfer",
        )
    )
    for _cand in _candidates:
        if (_cand / "structural_evidence.py").is_file() and str(_cand) not in sys.path:
            sys.path.insert(0, str(_cand))
            break
    from structural_evidence import analyze_constraints
from .contracts import digest


@dataclass(frozen=True)
class StructuralConstraintEvidence:
    source_id: str
    revision_id: str
    locator_digest: str
    constraint_digest: str
    equation_count: int
    variable_count: int
    coefficient_rank: int
    augmented_rank: int
    consistent: bool
    contradiction_witness: tuple[str, ...] | None
    epistemic_scope: str = "constraints extracted from the supplied observation only"

    def to_dict(self) -> dict:
        return {
            "source_id": self.source_id,
            "revision_id": self.revision_id,
            "locator_digest": self.locator_digest,
            "constraint_digest": self.constraint_digest,
            "equation_count": self.equation_count,
            "variable_count": self.variable_count,
            "coefficient_rank": self.coefficient_rank,
            "augmented_rank": self.augmented_rank,
            "consistent": self.consistent,
            "contradiction_witness": self.contradiction_witness,
            "epistemic_scope": self.epistemic_scope,
        }


def compose_structural_constraints(
    *, source_id: str, revision_id: str, locator: Mapping,
    coefficients: Sequence[Sequence[int]], rhs: Sequence[int],
) -> StructuralConstraintEvidence:
    """Attach a globally checked rational constraint system to source lineage."""
    for name, value in (("source_id", source_id), ("revision_id", revision_id)):
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
            raise ValueError(f"{name} must be a 64-character lowercase SHA-256 digest")
    if not isinstance(locator, Mapping):
        raise TypeError("locator must be a mapping")
    report = analyze_constraints(coefficients, rhs)
    canonical_coefficients = [[str(value) for value in row] for row in coefficients]
    canonical_rhs = [str(value) for value in rhs]
    return StructuralConstraintEvidence(
        source_id=source_id,
        revision_id=revision_id,
        locator_digest=digest("filevisor.structural-locator.v1", dict(locator)),
        constraint_digest=digest("filevisor.structural-constraints.v1", {
            "coefficients": canonical_coefficients, "rhs": canonical_rhs,
        }),
        equation_count=report.equation_count,
        variable_count=report.variable_count,
        coefficient_rank=report.coefficient_rank,
        augmented_rank=report.augmented_rank,
        consistent=report.consistent,
        contradiction_witness=(
            tuple(str(value) for value in report.contradiction_witness)
            if report.contradiction_witness is not None else None
        ),
    )
