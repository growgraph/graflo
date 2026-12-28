"""Graph manifest model for complete ingestion contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pydantic import AliasChoices, ConfigDict, field_validator, model_validator
from pydantic import Field as PydanticField

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.i_json import require_i_json
from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge import Edge

from .bindings import Bindings
from .ingestion.model import IngestionModel
from .provenance import ManifestMetadata

if TYPE_CHECKING:
    from .aggregate_inference import AggregateInference


class GraphManifest(ConfigBaseModel):
    """A GSTL manifest: the graph schema, the ingestion model and the bindings."""

    model_config = ConfigDict(populate_by_name=True)

    graph_schema: Schema | None = PydanticField(
        default=None,
        description="Logical graph schema contract.",
        validation_alias=AliasChoices("schema", "graph_schema"),
        serialization_alias="schema",
    )
    ingestion_model: IngestionModel | None = PydanticField(
        default=None,
        description="Ingestion resources and transforms.",
    )
    bindings: Bindings | None = PydanticField(
        default=None,
        description="Bindings mapping resources to concrete data sources.",
    )
    maintained: bool = PydanticField(
        default=False,
        description=(
            "True when the graph is kept up to date from its sources: each record "
            "replaces what it wrote before. Every resource then carries an "
            "``aggregate`` block, and types may carry marks; lifting the "
            "aggregate aspect sets it."
        ),
    )
    metadata: ManifestMetadata | None = PydanticField(
        default=None,
        description=(
            "Manifest-level identity: name, description and provenance. "
            "Excluded from this manifest's own content hash — a content "
            "address that covered its name or its lineage would not be "
            "path-independent, and two routes to the same world model could "
            "never be recognised as equal."
        ),
    )

    @field_validator("ingestion_model", mode="after")
    @classmethod
    def _drop_empty_ingestion(
        cls, value: IngestionModel | None
    ) -> IngestionModel | None:
        # A block exists exactly when it holds something.
        return None if value is not None and value.holds_nothing else value

    @classmethod
    def from_config(cls, data: dict[str, Any]) -> GraphManifest:
        """Build a manifest from a Python mapping payload."""
        return cls.from_dict(data)

    def _yaml_payload(self) -> Any:
        """The dump in written order: sets sorted, identifying keys first."""
        from graflo.architecture.evolution.layout import layout_payload

        return layout_payload(self, super()._yaml_payload())

    @model_validator(mode="after")
    def _validate_manifest(self) -> GraphManifest:
        if (
            self.graph_schema is None
            and self.ingestion_model is None
            and self.bindings is None
        ):
            raise ValueError(
                "GraphManifest requires at least one block: "
                "schema, ingestion_model, or bindings."
            )
        require_i_json(self)
        # Normal form at construction, so a loaded manifest hashes as a finished one.
        self.normalize()
        return self

    def normalize(self) -> None:
        """Bring the schema, then the ingestion model against it, to normal form.

        The only mutator of the contract; idempotent. A constructed manifest is
        already in normal form unless it was changed in place since. An
        ingestion block holding nothing becomes no block.
        """
        if self.ingestion_model is not None and self.ingestion_model.holds_nothing:
            self.ingestion_model = None
        if self.graph_schema is None:
            return
        self.graph_schema.normalize()
        if self.ingestion_model is not None:
            self.ingestion_model.normalize(self.graph_schema.core_schema)

    def validate(self, *, strict_references: bool = True) -> None:  # ty: ignore[incompatible-method-override]
        """Check the schema, then every resource against it.

        Pure: reads a normalized manifest and never changes it. Refuses exactly
        what :meth:`finish_init` refuses.

        Raises:
            ValueError: The first check that fails.
        """
        self._validate_bound_resources()
        if self.graph_schema is None:
            self._validate_aggregates({})
            return
        self.graph_schema.validate()
        produced: dict[str, set[str]] = {}
        if self.ingestion_model is not None:
            produced = self.ingestion_model.validate(
                self.graph_schema.core_schema,
                strict_references=strict_references,
                target_db_flavor=self.graph_schema.db_profile.db_flavor,
            )
        self._validate_aggregates(produced)

    def finish_init(
        self,
        *,
        strict_references: bool = True,
    ) -> None:
        """Normalize, validate, and build the ingestion runtimes.

        Building the runtimes never changes the schema: an edge a pipeline
        emits that the schema lacks is reported by
        :meth:`undeclared_pipeline_edges`, not added.
        """
        self._validate_aggregates(self._build(strict_references=strict_references))

    def _build(self, *, strict_references: bool = True) -> dict[str, set[str]]:
        """:meth:`finish_init` up to the aggregate check; the types each resource produces."""
        self._validate_bound_resources()
        if self.graph_schema is None:
            return {}
        self.graph_schema.normalize()
        self.graph_schema.validate()
        if self.ingestion_model is None:
            return {}
        # Normalizes, then builds the runtimes once, which validates them.
        self.ingestion_model.finish_init(
            self.graph_schema.core_schema,
            strict_references=strict_references,
            target_db_flavor=self.graph_schema.db_profile.db_flavor,
        )
        return self.ingestion_model.produced_vertex_names()

    def undeclared_pipeline_edges(self) -> list[Edge]:
        """The edges the pipelines emit that the schema does not declare.

        Read from the runtimes :meth:`finish_init` built; empty without a
        schema or an ingestion block. Declare them with an ``add_edges`` op.
        """
        if self.graph_schema is None or self.ingestion_model is None:
            return []
        return self.ingestion_model.undeclared_pipeline_edges(
            self.graph_schema.core_schema
        )

    def dangling_bound_resources(self) -> list[str]:
        """Resources the bindings name that the ingestion model does not declare.

        Empty without an ingestion block: bindings alone may name any resource.
        """
        if self.bindings is None or self.ingestion_model is None:
            return []
        declared = {resource.name for resource in self.ingestion_model.resources}
        return sorted(self.bindings.bound_resource_names() - declared)

    def _validate_aggregates(
        self,
        produced: dict[str, set[str]],
        inferred: AggregateInference | None = None,
    ) -> None:
        """Refuse aggregate declarations the manifest cannot honour (``maintained``).

        Args:
            produced: The vertex types each resource can produce, by name.
            inferred: What the ingestion model implies, when the caller has
                just computed it from these resources; computed otherwise.
        """
        from .aggregate import aggregate_errors

        errors = aggregate_errors(
            inferred=inferred,
            maintained=self.maintained,
            core_schema=(
                self.graph_schema.core_schema if self.graph_schema is not None else None
            ),
            resources=(
                self.ingestion_model.resources
                if self.ingestion_model is not None
                else []
            ),
            produced=produced,
            transforms=(
                {t.name: t for t in self.ingestion_model.transforms if t.name}
                if self.ingestion_model is not None
                else {}
            ),
            container_writers=(
                self.ingestion_model.container_writers
                if self.ingestion_model is not None
                else []
            ),
        )
        if errors:
            raise ValueError("aggregate: " + "; ".join(errors))

    def _validate_bound_resources(self) -> None:
        if dangling := self.dangling_bound_resources():
            raise ValueError(
                f"bindings name resources the ingestion model does not declare: "
                f"{dangling}"
            )

    def require_schema(self) -> Schema:
        if self.graph_schema is None:
            raise ValueError("GraphManifest is missing required 'schema' block.")
        return self.graph_schema

    def require_ingestion_model(self) -> IngestionModel:
        if self.ingestion_model is None:
            raise ValueError(
                "GraphManifest is missing required 'ingestion_model' block."
            )
        return self.ingestion_model

    def require_bindings(self) -> Bindings:
        if self.bindings is None:
            raise ValueError("GraphManifest is missing required 'bindings' block.")
        return self.bindings
