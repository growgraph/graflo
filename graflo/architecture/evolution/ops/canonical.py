"""Canonical vocabulary maps and the op that applies one."""

from __future__ import annotations

from typing import Any, ClassVar, Literal

from pydantic import Field as PydanticField
from pydantic import model_validator

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.refusal import RefusalKind
from graflo.architecture.schema.edge import normalize_inverse_mapping

from .accept import (
    REMOVED_FLAG_KINDS,
    AcceptEntry,
    check_acceptable,
    refuse_removed_keys,
)
from .validation import (
    refuse_unaccepted_merges,
    validate_rename_map_is_injective,
    validate_vocabulary_is_idempotent,
    validate_vocabulary_map,
    vocabulary_groups,
)


class CanonicalMap(ConfigBaseModel):
    """Declared translation of a source vocabulary into canonical names.

    A partial function on names, identity where unmapped: ``vertices`` maps
    source class names to canonical class names, ``relations`` does the same
    for relation names, and ``properties`` maps, per *source* class name,
    source property names to canonical property names — including for
    classes whose name does not change. Two sources sharing a target is a
    merge and must be accepted (``accept: [map-merge]``).

    It is a **vocabulary**, so it is idempotent: a canonical name is a fixed
    point that no entry maps away from. A chain (``{X: Z, Z: Q}``) or a swap
    is refused at construction — that shape is a relabel, which
    :class:`CanonicalizeOp` expresses directly. The rule is what lets two
    maps, or a map and an equivalence, be checked for agreement without
    asking in which order they were written.

    ``inverses`` and ``symmetric`` carry relation semantics in *canonical*
    names: the pairs that read one fact from its two endpoints, and the
    relations that are their own inverse. They follow the rule of
    :class:`DeclareEdgeInversesOp` (every relation at most one inverse) and
    may not name a relation the map renames away.

    A whole vocabulary is lowered onto one manifest by
    :func:`~graflo.architecture.evolution.vocabulary.plan_relation_vocabulary`,
    names alone by
    :func:`~graflo.architecture.evolution.canonical.canonical_map_to_ops`.
    On :attr:`MergeManifestsOp.canonical_maps` the map names the union's
    classes, is checked against the declared equivalences, and declares its
    relation semantics on the union.
    """

    vertices: dict[str, str] = PydanticField(
        default_factory=dict,
        description="Class rename map: ``{source_class: canonical_class}``.",
    )
    properties: dict[str, dict[str, str]] = PydanticField(
        default_factory=dict,
        description=(
            "Per-source-class property rename map: "
            "``{source_class: {source_attr: canonical_attr}}``."
        ),
    )
    relations: dict[str, str] = PydanticField(
        default_factory=dict,
        description="Relation rename map: ``{source_relation: canonical_relation}``.",
    )
    inverses: dict[str, str] = PydanticField(
        default_factory=dict,
        description=(
            "Inverse pairs in canonical names: ``{relation: inverse_relation}``, "
            "either order."
        ),
    )
    symmetric: list[str] = PydanticField(
        default_factory=list,
        description="Canonical relations that are their own inverse.",
    )
    accept: list[AcceptEntry] = PydanticField(
        default_factory=list,
        description=(
            "Refusals this map accepts. `map-merge`: two sources share a "
            "canonical target, a merge rather than a rename (subjects: the "
            "targets). `dangling-entry`: entries naming nothing in the manifest "
            "are dropped and logged, for a vocabulary broader than any one "
            "manifest (subjects: the entries' source names). `self-relation` "
            "and `observation-fusion`: consequences of a merge this map makes "
            "(subjects: the merged names)."
        ),
    )

    #: The refusal kinds a canonical map's ``accept`` may name.
    ACCEPTABLE: ClassVar[frozenset[RefusalKind]] = frozenset(
        {"map-merge", "dangling-entry", "self-relation", "observation-fusion"}
    )

    @model_validator(mode="before")
    @classmethod
    def _refuse_removed_flags(cls, data: Any) -> Any:
        refuse_removed_keys(data, REMOVED_FLAG_KINDS, site="CanonicalMap")
        return data

    @model_validator(mode="after")
    def _validate_maps(self) -> CanonicalMap:
        check_acceptable(self.accept, self.ACCEPTABLE, site="CanonicalMap")
        # Identity entries (source == target) are excluded: a lowered cluster
        # map deliberately carries one for every member, including the merged
        # name itself, to declare it a member of its own group -- that self
        # entry must not read as a collision here. The op the map lowers to
        # counts it, which is where the merge is accepted.
        refuse_unaccepted_merges(
            {s: t for s, t in self.vertices.items() if s != t},
            {s: t for s, t in self.relations.items() if s != t},
            accept=self.accept,
            kind="canonical map",
        )
        validate_vocabulary_is_idempotent(self.vertices, kind="canonical vertex")
        validate_vocabulary_is_idempotent(self.relations, kind="canonical relation")
        for source_class, attr_map in self.properties.items():
            validate_rename_map_is_injective(
                attr_map,
                kind=f"canonical property (class {source_class!r})",
                merge_hint="a transform that combines the fields upstream",
            )
            validate_vocabulary_is_idempotent(
                attr_map, kind=f"canonical property (class {source_class!r})"
            )
        inverses, symmetric = normalize_inverse_mapping(
            self.inverses, self.symmetric, kind="canonical map"
        )
        object.__setattr__(self, "inverses", inverses)
        object.__setattr__(self, "symmetric", symmetric)
        renamed_away = sorted(
            {s for s, t in self.relations.items() if s != t} & self.semantic_relations
        )
        if renamed_away:
            raise ValueError(
                "canonical map: relation semantics are stated in canonical names, "
                f"but these are renamed away by `relations`: {renamed_away}"
            )
        return self

    @property
    def semantic_relations(self) -> set[str]:
        """Every relation the map's ``inverses`` and ``symmetric`` name."""
        return {
            *self.inverses,
            *self.inverses.values(),
            *self.symmetric,
        }

    @property
    def has_semantics(self) -> bool:
        """Whether the map declares any inverse pair or symmetric relation."""
        return bool(self.inverses or self.symmetric)

    def canonical_class(self, source_class: str) -> str:
        """Canonical name of *source_class* (itself when unmapped)."""
        return self.vertices.get(source_class, source_class)

    def canonical_relation(self, source_relation: str) -> str:
        """Canonical name of *source_relation* (itself when unmapped)."""
        return self.relations.get(source_relation, source_relation)

    @property
    def vertex_targets(self) -> set[str]:
        """Canonical class names this map establishes (targets of a real rename)."""
        return {t for s, t in self.vertices.items() if s != t}

    @property
    def relation_targets(self) -> set[str]:
        """Canonical relation names this map establishes."""
        return {t for s, t in self.relations.items() if s != t}

    def canonical_property_names(self, canonical_class: str) -> set[str]:
        """Canonical property names the map establishes on *canonical_class*."""
        names: set[str] = set()
        for source_class, attr_map in self.properties.items():
            if self.canonical_class(source_class) == canonical_class:
                names.update(new for old, new in attr_map.items() if old != new)
        return names


class CanonicalizeOp(ConfigBaseModel):
    """Relabel classes, properties and relations by one vocabulary map, in one step.

    The map is a partial function on names — identity where unmapped — applied
    simultaneously over the original schema, so a chain (``{X: Z, Z: Q}``) and
    a swap resolve without an intermediate state, and the fibers of the map
    are exactly the groups that merge. A target that already exists and does
    not move must be declared a member of its own group with a self entry
    (``Company: Company``); otherwise the op refuses rather than merging into
    it silently. ``properties`` is keyed by the *source* class name and is
    applied before the class relabel.

    This is the single lowering of a
    :class:`~graflo.architecture.evolution.canonical.CanonicalMap`, and the
    per-side step of
    :func:`~graflo.architecture.evolution.merge.merge_manifests`.
    """

    op: Literal["canonicalize"] = "canonicalize"
    vertices: dict[str, str] = PydanticField(
        default_factory=dict,
        description="Class map: ``{source_class: canonical_class}``.",
    )
    properties: dict[str, dict[str, str]] = PydanticField(
        default_factory=dict,
        description=(
            "Per-source-class property map: "
            "``{source_class: {source_attr: canonical_attr}}``."
        ),
    )
    relations: dict[str, str] = PydanticField(
        default_factory=dict,
        description="Relation map: ``{source_relation: canonical_relation}``.",
    )
    accept: list[AcceptEntry] = PydanticField(
        default_factory=list,
        description=(
            "Refusals this relabel accepts. `map-merge`: a group of more than "
            "one class or relation collapses onto one target (subjects: the "
            "targets). `self-relation`: an edge between two sources becomes an "
            "edge from the merged class to itself. `observation-fusion`: "
            "sources produced in one accumulator slot (the same pipeline level "
            "and `role`, or both bare) fuse into one node. Subjects of the last "
            "two: the merged names."
        ),
    )

    #: The refusal kinds a relabel's ``accept`` may name.
    ACCEPTABLE: ClassVar[frozenset[RefusalKind]] = frozenset(
        {"map-merge", "self-relation", "observation-fusion", "key-union"}
    )

    @model_validator(mode="before")
    @classmethod
    def _refuse_removed_flags(cls, data: Any) -> Any:
        refuse_removed_keys(
            data,
            ("allow_merges", "allow_self_relations", "allow_observation_fusion"),
            site="canonicalize",
        )
        return data

    @model_validator(mode="after")
    def _validate_map(self) -> CanonicalizeOp:
        check_acceptable(self.accept, self.ACCEPTABLE, site="canonicalize")
        validate_vocabulary_map(
            self.vertices,
            self.relations,
            self.properties,
            accept=self.accept,
            kind="canonicalize",
        )
        return self

    @property
    def vertex_groups(self) -> dict[str, list[str]]:
        """``{target: [members]}`` over ``vertices``, self entries included."""
        return vocabulary_groups(self.vertices)

    @property
    def relation_groups(self) -> dict[str, list[str]]:
        """``{target: [members]}`` over ``relations``, self entries included."""
        return vocabulary_groups(self.relations)

    @property
    def merges(self) -> bool:
        """Whether any class or relation group has more than one member."""
        return any(
            len(members) > 1
            for groups in (self.vertex_groups, self.relation_groups)
            for members in groups.values()
        )
