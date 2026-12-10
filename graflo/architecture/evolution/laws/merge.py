"""The laws of the merge ops: how each applies, what it writes and reads, how it is undone."""

from __future__ import annotations

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.refusal import OpRefusal

from .. import ops
from ..footprint import _reads_nothing, _whole_manifest_writes
from ..ops import MergeManifestsOp
from . import register


def _refuse_merge_manifests(manifest: GraphManifest, op: MergeManifestsOp) -> None:
    raise OpRefusal(
        "merge_manifests is binary; use "
        "graflo.architecture.evolution.merge_manifests(left, right, op)",
        check="invalid-op",
    )


register(
    ops.MergeManifestsOp,
    apply=_refuse_merge_manifests,
    writes=_whole_manifest_writes,
    reads=_reads_nothing,
    irreversible="merge is binary; there is no single prior manifest",
)
