"""Runtime resource executor (schema-bound, not serializable)."""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable, Sequence
from functools import cached_property
from typing import Any

from pydantic import ValidationError

from graflo.architecture.contract.ingestion.resource import (
    EdgeInferSpec,
    ResourceConfig,
    pipeline_find_selectors,
    pipeline_has_unbounded_router,
    role_reach,
)
from graflo.architecture.contract.ingestion.steps import ActorConfig
from graflo.architecture.contract.ingestion.tombstone import (
    record_fields_resource,
    tombstone_resource,
)
from graflo.architecture.contract.ingestion.transform import ProtoTransform
from graflo.architecture.graph_types.context import ResourceCastResult
from graflo.architecture.graph_types.edge_derivation import EdgeDerivationRegistry
from graflo.architecture.graph_types.identifiers import EdgeId, GraphEntity
from graflo.architecture.graph_types.location import LocationIndex
from graflo.architecture.graph_types.transform import (
    merge_observation_with_transform_buffer,
)
from graflo.architecture.pipeline.runtime.actor import (
    ActorInitContext,
    ActorWrapper,
    EdgeActor,
)
from graflo.architecture.pipeline.runtime.actor.base import check_reference
from graflo.architecture.pipeline.runtime.executor import ActorExecutor
from graflo.architecture.pipeline.runtime.parts import PartError, PartSplit
from graflo.architecture.pipeline.runtime.tombstone import TombstoneCast
from graflo.architecture.schema.edge import Edge, EdgeConfig
from graflo.architecture.schema.vertex import VertexConfig
from graflo.architecture.tables.aggregates import version_text
from graflo.onto import DBType
from graflo.util.casting import apply_type_casters, resolve_type_casters

logger = logging.getLogger(__name__)


def strip_trivial_top_level_fields(doc: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of *doc* without None or empty-string values."""
    return {k: v for k, v in doc.items() if v is not None and v != ""}


def resolve_effective_vertex_names(
    resource_vertex_names: set[str],
    *,
    allowed_vertex_names: set[str] | None,
) -> set[str] | None:
    """Vertex names for resource-scoped filtering (runtime config and post-cast)."""
    if resource_vertex_names:
        effective = set(resource_vertex_names)
        if allowed_vertex_names is not None:
            effective &= allowed_vertex_names
        return effective
    if allowed_vertex_names is not None:
        return set(allowed_vertex_names)
    return None


def filter_vertex_config_for_resource(
    vertex_config: VertexConfig,
    *,
    resource_vertex_names: set[str],
    allowed_vertex_names: set[str] | None,
) -> VertexConfig:
    """Derive a filtered VertexConfig for runtime actor execution."""
    effective = resolve_effective_vertex_names(
        resource_vertex_names,
        allowed_vertex_names=allowed_vertex_names,
    )
    if effective is None:
        return vertex_config
    filtered_force_types = {
        name: vertex_config.force_types[name]
        for name in effective
        if name in vertex_config.force_types
    }
    return VertexConfig(
        vertices=vertex_config.among(effective),
        force_types=filtered_force_types,
        identity_from_all_properties=vertex_config.identity_from_all_properties,
    )


def edge_config_for_resource(
    edge_config: EdgeConfig, vertex_names: set[str]
) -> EdgeConfig:
    """A private copy of the edges between *vertex_names*, for one runtime.

    Steps merge into their runtime's copy while initialising (and steps naming
    edges per document, while casting), so each runtime needs its own. An edge
    with an endpoint outside *vertex_names* is never read by a resource that
    produces only those vertices, so it is not copied: a runtime costs what
    its resource touches, not the whole schema. The inverse and symmetric
    tables are kept whole, since a relation-less template edge takes its
    relation from the data. With no vertex names every edge is copied.
    """
    edges = (
        [edge_config.edge_for(eid) for eid in edge_config.ids_between(vertex_names)]
        if vertex_names
        else edge_config.edges
    )
    payload = edge_config.to_dict(skip_defaults=False, exclude={"edges"})
    payload["edges"] = [edge.to_dict(skip_defaults=False) for edge in edges]
    return EdgeConfig.model_validate(payload)


class ResourceRuntime:
    """Fully initialized resource executor for document casting."""

    def __init__(
        self,
        config: ResourceConfig,
        vertex_config: VertexConfig,
        edge_config: EdgeConfig,
        transforms: dict[str, ProtoTransform],
        *,
        strict_references: bool = True,
        allowed_vertex_names: set[str] | None = None,
        target_db_flavor: DBType | None = None,
        mint_assigned: bool = True,
    ) -> None:
        self.config = config
        # Retained to build the runtimes its tombstones are read and cast with.
        self._transforms = transforms
        self._schema_configs = (vertex_config, edge_config)
        self._strict_references = strict_references
        self._allowed_vertex_names = allowed_vertex_names
        # Retained so the runtime can describe itself: rebuilding it elsewhere (a cast
        # worker process) has to reproduce the same flavor-dependent behaviour.
        self._target_db_flavor = target_db_flavor
        self._mint_assigned = mint_assigned
        self._type_casters = resolve_type_casters(config.types)
        self._root = ActorWrapper(*config.pipeline)
        # Read before finish_init changes any actor: as a fresh tree would give.
        self._pipeline_edge_ids = self._edge_ids_of(self._root)
        self._executor = ActorExecutor(self._root)

        runtime_vertex_config, local_edge_config = self._filter_vertex_edge_configs(
            vertex_config,
            edge_config,
            allowed_vertex_names=allowed_vertex_names,
        )
        self._vertex_config = runtime_vertex_config
        self._edge_config = local_edge_config

        self._validate_vertex_references(
            vertex_config, strict_references=strict_references
        )
        self._validate_infer_edge_spec_targets(self._edge_config)

        edge_derivation_registry = EdgeDerivationRegistry()
        self._edge_derivation_registry = edge_derivation_registry
        try:
            found_by = pipeline_find_selectors(
                config.pipeline, known_vertices=vertex_config.names
            )
        except ValueError as exc:
            raise ValueError(f"Resource {config.name!r}: {exc}") from exc
        # Validated over the whole schema, registered only for the classes this
        # runtime writes: an excluded class would make endpoint matching (and
        # its serialized write path) look necessary when it is not.
        runtime_vertices = runtime_vertex_config.vertex_set
        self._attached_selectors = {
            vertex: selector
            for vertex, selector in found_by.items()
            if vertex in runtime_vertices
        }
        for vertex, selector in self._attached_selectors.items():
            edge_derivation_registry.attach(vertex, selector)

        infer_edge_except = self._build_infer_except()
        init_ctx = self._build_init_context(
            transforms=transforms,
            edge_derivation=edge_derivation_registry,
            infer_edge_except=infer_edge_except,
            strict_references=strict_references,
            allowed_vertex_names=allowed_vertex_names,
            target_db_flavor=target_db_flavor,
            mint_assigned=mint_assigned,
        )
        logger.debug("total resource actor count : %s", self._root.count())
        try:
            self._root.finish_init(init_ctx=init_ctx)
        except ValidationError as exc:
            # A step's own model refusing: its structured errors stay intact.
            exc.add_note(f"in resource {config.name!r}")
            raise
        except ValueError as exc:
            raise ValueError(f"Resource {config.name!r}: {exc}") from exc
        self._has_dynamic_edge_steps = any(
            isinstance(actor, EdgeActor) and actor.is_dynamic
            for actor in self._root.collect_actors()
        )

        logger.debug("total resource actor count (after init): %s", self._root.count())
        self._init_extra_weights()

    @property
    def name(self) -> str:
        return self.config.name

    @property
    def keeps_linear(self) -> bool:
        """Whether a write of this resource reads each document's entities
        (``GraphContainer.linear``): only an ``extra_weights`` rule does."""
        return any(entry.vertex_weights for entry in self.config.extra_weights)

    @property
    def vertex_config(self) -> VertexConfig:
        return self._vertex_config

    @property
    def edge_config(self) -> EdgeConfig:
        return self._edge_config

    @property
    def target_db_flavor(self) -> DBType | None:
        """Target flavor this runtime was built for, if any."""
        return self._target_db_flavor

    @property
    def mint_assigned(self) -> bool:
        """Whether the cast mints a UUID for an assigned vertex the source gives none."""
        return self._mint_assigned

    @property
    def edge_derivation(self) -> EdgeDerivationRegistry:
        """Ingestion-time edge behaviour resolved for this resource.

        The write stage reads endpoint identity selection from here.
        """
        return self._edge_derivation_registry

    @property
    def attached_selectors(self) -> dict[str, str]:
        """The secondary identity each class this resource attaches is found by."""
        return dict(self._attached_selectors)

    @property
    def root(self) -> ActorWrapper:
        return self._root

    @property
    def type_casters(self) -> dict[str, Callable[..., Any]]:
        return self._type_casters

    @property
    def has_dynamic_edge_steps(self) -> bool:
        """Whether a step names its edges per document.

        Such a step registers each new edge on this runtime's edge config while
        documents are cast, which later documents then see. A copy of the
        runtime in a worker process would keep its own registrations, so the
        resource is cast in process.
        """
        return self._has_dynamic_edge_steps

    def collect_vertex_names(self) -> set[str]:
        """Vertex types this resource can produce.

        The names its pipeline states, plus every class in scope when an
        unbounded ``vertex_router`` is among the steps: it routes an unmapped
        discriminator value as the class name, so the classes it can reach are
        the schema's, not its table's. A closed one (``type_map_only``) reaches
        only the classes its table states, a bounded one those its
        ``vertex_types`` lists.
        """
        return self._producible_vertex_names(self._vertex_config)

    def _producible_vertex_names(self, vertex_config: VertexConfig) -> set[str]:
        names = self.config.collect_vertex_names()
        if pipeline_has_unbounded_router(self.config.pipeline):
            names |= set(vertex_config.vertex_set)
        return names

    def count(self) -> int:
        return self._root.count()

    @staticmethod
    def edge_ids_from_pipeline(pipeline: Sequence[ActorConfig]) -> set[EdgeId]:
        """Collect (source, target, None) for every static EdgeActor in *pipeline*.

        A step that also writes its inverse (``emit_inverse``) feeds the reversed
        pair too, so that pair is collected with it: these ids keep inference off
        what the pipeline already writes.
        """
        return ResourceRuntime._edge_ids_of(ActorWrapper(*pipeline))

    @staticmethod
    def _edge_ids_of(root: ActorWrapper) -> set[EdgeId]:
        """:meth:`edge_ids_from_pipeline` of a tree not yet initialised."""
        edge_actors = [a for a in root.collect_actors() if isinstance(a, EdgeActor)]
        edge_ids: set[EdgeId] = set()
        for ea in edge_actors:
            if ea.edge is None:
                continue
            edge_ids.add((ea.edge.source, ea.edge.target, None))
            if ea.derivation.emit_inverse:
                edge_ids.add((ea.edge.target, ea.edge.source, None))
        return edge_ids

    def _filter_vertex_edge_configs(
        self,
        vertex_config: VertexConfig,
        edge_config: EdgeConfig,
        *,
        allowed_vertex_names: set[str] | None,
    ) -> tuple[VertexConfig, EdgeConfig]:
        # Scoped by what the pipeline can produce, not by the names it states:
        # a router with a table entry or two would otherwise be cut down to
        # those classes and skip every other record it routes.
        producible = self._producible_vertex_names(vertex_config)
        runtime_vertex_config = filter_vertex_config_for_resource(
            vertex_config,
            resource_vertex_names=producible,
            allowed_vertex_names=allowed_vertex_names,
        )
        # Edges by the producible set, before allowed_vertex_names narrows it:
        # a step naming an excluded endpoint still merges into its declared edge.
        local_edge_config = edge_config_for_resource(edge_config, producible)
        return runtime_vertex_config, local_edge_config

    def _validate_vertex_references(
        self, vertex_config: VertexConfig, *, strict_references: bool = True
    ) -> None:
        known_vertices = vertex_config.names

        # Vertex *steps* naming an undeclared vertex are otherwise silently
        # dropped by filter_vertex_config_for_resource, so a pipeline that
        # writes nothing validates clean. Under strict references that is an
        # error: the resource claims to produce a vertex the schema lacks.
        def refuse() -> None:
            undeclared = sorted(
                name
                for name in self.config.collect_vertex_names()
                if name not in known_vertices
            )
            if undeclared:
                raise ValueError(
                    f"Resource '{self.config.name}' pipeline references undefined "
                    f"vertices: {undeclared}. Declare them in vertex_config, or fix "
                    "the step names (a common cause is a naming mismatch between "
                    "the vertex definition and the pipeline step)."
                )

        check_reference(strict_references, refuse)

        referenced_vertices: set[str] = set()

        for spec in self.config.infer_edge_only:
            referenced_vertices.add(spec.source)
            referenced_vertices.add(spec.target)
        for spec in self.config.infer_edge_except:
            referenced_vertices.add(spec.source)
            referenced_vertices.add(spec.target)
        for source, target, _ in self._pipeline_edge_ids:
            referenced_vertices.add(source)
            referenced_vertices.add(target)

        missing_vertices = sorted(
            name for name in referenced_vertices if name not in known_vertices
        )
        if missing_vertices:
            raise ValueError(
                "Resource dynamic edge references undefined vertices: "
                f"{missing_vertices}. "
                "Declare these vertices in vertex_config before using dynamic/inferred edges."
            )

    def _validate_infer_edge_spec_targets(self, edge_config: EdgeConfig) -> None:
        known_edge_ids = {edge_id for edge_id, _ in edge_config.items()}

        def _validate_list(field_name: str, specs: list[EdgeInferSpec]) -> None:
            unknown: list[EdgeId] = []
            for spec in specs:
                if not any(spec.matches(edge_id) for edge_id in known_edge_ids):
                    unknown.append(spec.edge_id)
            if unknown:
                raise ValueError(
                    f"Resource {field_name} contains unknown edge selectors: {unknown}"
                )

        _validate_list("infer_edge_only", self.config.infer_edge_only)
        _validate_list("infer_edge_except", self.config.infer_edge_except)

    def _build_infer_except(self) -> set[EdgeId]:
        infer_edge_except = {spec.edge_id for spec in self.config.infer_edge_except}
        if not self.config.infer_edge_only:
            infer_edge_except |= self._pipeline_edge_ids
        return infer_edge_except

    def _build_init_context(
        self,
        *,
        transforms: dict[str, ProtoTransform],
        edge_derivation: EdgeDerivationRegistry,
        infer_edge_except: set[EdgeId],
        strict_references: bool,
        allowed_vertex_names: set[str] | None,
        target_db_flavor: DBType | None,
        mint_assigned: bool,
    ) -> ActorInitContext:
        return ActorInitContext(
            vertex_config=self._vertex_config,
            edge_config=self._edge_config,
            transforms=transforms,
            edge_derivation=edge_derivation,
            allowed_vertex_names=allowed_vertex_names,
            infer_edges=self.config.infer_edges,
            infer_edge_only={spec.edge_id for spec in self.config.infer_edge_only},
            infer_edge_except=infer_edge_except,
            strict_references=strict_references,
            fail_fast=self.config.fail_fast,
            tolerate_transform_errors=self.config.tolerate_transform_errors,
            target_db_flavor=target_db_flavor,
            mint_assigned=mint_assigned,
            role_reach=role_reach(self.config.pipeline),
            root_groups=(
                {
                    root.type: frozenset(root.properties)
                    for root in self.config.aggregate.vertex_roots
                }
                if self.config.aggregate is not None
                else {}
            ),
        )

    def undeclared_edges(self, edge_config: EdgeConfig) -> list[Edge]:
        """Copies of the edges this resource's steps register that *edge_config* lacks."""
        declared = {edge_id for edge_id, _ in edge_config.items()}
        return [
            edge.model_copy(deep=True)
            for edge_id, edge in self._edge_config.items()
            if edge_id not in declared
        ]

    def _init_extra_weights(self) -> None:
        reg = self._edge_derivation_registry
        for entry in self.config.extra_weights:
            # Checked only: the config is normalized by its owner, never here.
            entry.edge.validate()
            if reg is not None and entry.vertex_weights:
                reg.merge_vertex_weights(entry.edge.edge_id, entry.vertex_weights)

    def prepared_document(self, doc: dict) -> dict[str, Any]:
        """A copy of *doc* as the pipeline receives it: trivial fields dropped
        when the resource asks, field types cast."""
        work_doc: dict[str, Any] = (
            strip_trivial_top_level_fields(doc)
            if self.config.drop_trivial_input_fields
            else dict(doc)
        )
        if self._type_casters:
            apply_type_casters(work_doc, self._type_casters)
        return work_doc

    def record_after_transforms(self, doc: dict) -> dict[str, Any]:
        """*doc* as its top-level transforms leave it: their outputs override
        its fields, and a renamed field is gone."""
        work_doc = self.prepared_document(doc)
        extraction_ctx = self._executor.extract(work_doc)
        return merge_observation_with_transform_buffer(
            work_doc, extraction_ctx.transform_buffer.get(LocationIndex(), [])
        )

    @cached_property
    def tombstones(self) -> TombstoneCast | None:
        """How this resource's tombstones are read and cast; ``None`` when its
        ``aggregate`` block names no ``deleted`` field."""
        block = self.config.aggregate
        if block is None or block.deleted is None:
            return None
        vertex_config, edge_config = self._schema_configs
        probe_config = record_fields_resource(
            self.config,
            self._transforms,
            [f for f in (block.deleted, block.version) if f is not None],
        )

        def build(config: ResourceConfig) -> ResourceRuntime:
            return ResourceRuntime(
                config,
                vertex_config,
                edge_config,
                self._transforms,
                strict_references=self._strict_references,
                allowed_vertex_names=self._allowed_vertex_names,
                target_db_flavor=self._target_db_flavor,
                mint_assigned=self._mint_assigned,
            )

        return TombstoneCast(
            block.deleted,
            version=block.version,
            probe=None if probe_config is None else build(probe_config),
            cast=build(
                tombstone_resource(self.config, vertex_config, self._transforms)
            ),
            # A record that is one edge removes its edge; a vertex root beside
            # it goes once none of the resource's edges touches it.
            groups=(
                {}
                if block.edge_roots
                else {root.type: tuple(root.properties) for root in block.vertex_roots}
            ),
            edge_roots=[root.edge_id for root in block.edge_roots],
        )

    @cached_property
    def part_split(self) -> PartSplit | None:
        """How this resource's records split into parts; ``None`` on a plain manifest."""
        if self.config.aggregate is None:
            return None
        vertex_config, edge_config = self._schema_configs
        return PartSplit(self.config.aggregate, vertex_config, edge_config)

    def cast_document(self, doc: dict) -> ResourceCastResult:
        """Process a document and return entities plus any tolerated transform failures.

        On a maintained manifest the result also holds the record's parts.

        Raises:
            PartError: The record's cast holds what no part can hold, or the
                record carries no version where its resource names one.
        """
        work_doc = self.prepared_document(doc)
        extraction_ctx = self._executor.extract(work_doc)
        result = self._executor.assemble_result(extraction_ctx)
        parts = None
        split = self.part_split
        if split is not None:
            parts = split.split(
                result.entities, self._version(work_doc, extraction_ctx)
            )
        return ResourceCastResult(
            entities=result.entities,
            transform_failures=list(extraction_ctx.transform_failures),
            attached=result.attached,
            parts=parts,
        )

    def _version(self, work_doc: dict[str, Any], extraction_ctx: Any) -> str | None:
        """The record's version as the part table orders it; ``None`` when none is named.

        Raises:
            PartError: The record carries no value for it.
        """
        block = self.config.aggregate
        if block is None or block.version is None:
            return None
        record = merge_observation_with_transform_buffer(
            work_doc, extraction_ctx.transform_buffer.get(LocationIndex(), [])
        )
        value = record.get(block.version)
        if value is None:
            raise PartError(
                f"the record carries no version: its field {block.version!r} is "
                "absent or null"
            )
        return version_text(value)

    def __call__(self, doc: dict) -> defaultdict[GraphEntity, list]:
        return self.cast_document(doc).entities


def build_resource_runtime(
    config: ResourceConfig,
    vertex_config: VertexConfig,
    edge_config: EdgeConfig,
    transforms: dict[str, ProtoTransform] | None = None,
    *,
    strict_references: bool = True,
    allowed_vertex_names: set[str] | None = None,
    target_db_flavor: DBType | None = None,
    mint_assigned: bool = True,
) -> ResourceRuntime:
    """Construct a fully initialized :class:`ResourceRuntime` from declarative config."""
    return ResourceRuntime(
        config,
        vertex_config,
        edge_config,
        transforms or {},
        strict_references=strict_references,
        allowed_vertex_names=allowed_vertex_names,
        target_db_flavor=target_db_flavor,
        mint_assigned=mint_assigned,
    )
