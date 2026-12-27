"""Planning the provenance aspect: ``SourceRecord``, ``Agent``, ``Activity`` and their edges.

A pure planner over the same op vocabulary as every other manifest change.
It needs no spec: which types read their facts from a source record and which a
record can name are all a caller may add, and the composed lift adds the state
and observation scaffolds to the first list itself.
"""

from __future__ import annotations

from collections.abc import Iterable

from graflo.architecture.contract.manifest import GraphManifest

from ...ops import ManifestOp
from ..base import LiftError
from ..join import join
from . import vocabulary as vocab


def plan_provenance(
    manifest: GraphManifest,
    *,
    attach: Iterable[str] = (),
    mentions: Iterable[str] = (),
) -> list[ManifestOp]:
    """The ops that make lineage expressible in *manifest*.

    ``SourceRecord -wasAttributedTo-> Agent`` and ``SourceRecord
    -wasGeneratedBy-> Activity`` are emitted even when there is nothing else to
    attach: they make the schema *able* to say where a fact came from, who
    produced it and in which run, which is the question the world-model
    profile asks.

    The vocabulary is joined with what the manifest has
    (:func:`~graflo.architecture.evolution.aspects.join.join`): a
    ``SourceRecord`` or ``Agent`` it already declares keeps its own properties
    and gains the aspect's missing ones, so manifests that carry the
    vocabulary, such as source kits, compose and lift in any order.

    Args:
        manifest: the manifest to lift, already ``finish_init()``-ed.
        attach: vertex type names that gain a ``wasDerivedFrom`` edge to
            ``SourceRecord``, in this order. The caller vouches that each one
            exists or is added by the same change set.
        mentions: vertex type names ``SourceRecord`` gains a ``mentions`` edge to,
            in this order, on the same terms. When there are any, ``Assertion``
            is added too, with ``subject`` and ``object`` edges to each, a
            ``wasGeneratedBy`` edge to ``Activity`` and a ``wasAttributedTo``
            edge to ``Agent``.

    Raises:
        LiftError: the manifest has no schema, or declares part of the
            vocabulary in a way that contradicts it.
    """
    schema = manifest.graph_schema
    if schema is None:
        raise LiftError(
            "cannot lift a manifest with no schema block: there are no types to "
            "attach provenance to"
        )
    named = list(mentions)
    # A type a record can name is a type a record can state something about.
    statements = (
        [
            vocab.derived_from_edge(vocab.ASSERTION),
            vocab.stated_by_edge(),
            vocab.confirmed_by_edge(),
        ]
        + [vocab.subject_edge(name) for name in named]
        + [vocab.object_edge(name) for name in named]
        if named
        else []
    )
    return join(
        schema.core_schema,
        vertices=[
            vocab.source_record_vertex(),
            vocab.agent_vertex(),
            vocab.activity_vertex(),
            *([vocab.assertion_vertex()] if named else []),
        ],
        edges=[
            *(vocab.derived_from_edge(name) for name in attach),
            *(vocab.mentions_edge(name) for name in named),
            vocab.attributed_to_edge(),
            vocab.generated_by_edge(),
            *statements,
        ],
    )


__all__ = ["plan_provenance"]
