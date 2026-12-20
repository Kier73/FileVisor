# Structural constraint observations

Date: 2026-12-20

## Existing foundation

FileVisor already treats remote data as an address space and observations as
the communication boundary. Its current observer emits plan, evidence,
result and receipt events; HTTPS range access is bounded and source revisions
are checked.

This is a natural place to attach structural constraints without materializing
the entire remote object.

## Proposed observation contract

A structural observation should reference, not replace, the existing receipt:

- source ID and revision ID;
- exact locator or byte range;
- representation / feature schema version;
- observation digest and evidence scope;
- extracted constraint rows and right-hand side;
- rank increment and innovation witness, if exact coordinates apply;
- global consistency verdict;
- unresolved or contradictory evidence references.

The shared exact algebra lives in
[In-Formation-Space](https://github.com/Kier73/In-Formation-Space/tree/bsd-structural-transfer-20261220/experiments/bsd-structural-transfer).

## Operating rules

1. Read only the requested range under existing budgets.
2. Convert a partial read into source-linked observations.
3. Add constraints only when their coordinate schema is declared.
4. Preserve contradiction rather than averaging incompatible observations.
5. Store compact verified structural artifacts only when explicitly requested
   or required by a resumable checkpoint.
6. On recovery, distinguish replaying a committed interpretation from
   rereading the remote source; revalidate if its source revision is no longer
   pinned or its evidence scope is insufficient.

## Non-claims

A rank increase establishes novelty relative to the supplied finite feature
rows, not semantic importance. A consistent set of extracted constraints
does not prove that the remote source is truthful. Partial observations do not
establish properties of unobserved bytes.
