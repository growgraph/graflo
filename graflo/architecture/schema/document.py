"""Full graph schema document (metadata + core + DB profile)."""

from __future__ import annotations

import pathlib
from typing import TYPE_CHECKING

import yaml
from pydantic import AliasChoices, model_validator
from pydantic import Field as PydanticField
from suthing import slugify

from graflo.architecture.base import ConfigBaseModel
from graflo.architecture.schema.core import CoreSchema
from graflo.architecture.schema.database_features import DatabaseProfile
from graflo.architecture.schema.metadata import GraphMetadata
from graflo.architecture.schema.namespace import resolve_namespace
from graflo.onto import DBType

if TYPE_CHECKING:
    from .db_aware import SchemaDBAware


class Schema(ConfigBaseModel):
    """Graph schema (A+B): metadata, core schema, and DB profile."""

    metadata: GraphMetadata = PydanticField(
        ...,
        description="Schema metadata and versioning (name, version).",
    )
    core_schema: CoreSchema = PydanticField(
        ...,
        description="Core schema model (vertices + edges).",
        validation_alias=AliasChoices("core_schema", "graph"),
    )
    db_profile: DatabaseProfile = PydanticField(
        default_factory=DatabaseProfile,
        description=(
            "Database-specific physical profile (secondary indexes, naming, TigerGraph GSQL "
            "DEFAULT overrides via default_property_values, etc.)."
        ),
    )

    @model_validator(mode="after")
    def _init_schema(self) -> Schema:
        self.normalize()
        self.validate()
        return self

    def finish_init(self) -> None:
        """Normalize, then validate."""
        self.normalize()
        self.validate()

    def normalize(self) -> None:
        """Bring the core schema, then the profile against it, to normal form.

        The only mutator of the schema half; idempotent.
        """
        self.core_schema.normalize()
        self.db_profile.normalize(
            self.core_schema.vertex_config, self.core_schema.edge_config
        )

    def validate(self) -> None:  # ty: ignore[incompatible-method-override]
        """Check the core schema, hierarchy IRIs, reserved names and the profile.

        Pure: reads a normalized schema and never changes it.

        Raises:
            ValueError: The first check that fails.
        """
        from .hierarchy import check_hierarchy_iris

        self.core_schema.validate()
        check_hierarchy_iris(self.metadata, self.core_schema)
        self._check_reserved_names()
        self.db_profile.validate(
            self.core_schema.vertex_config, self.core_schema.edge_config
        )

    def effective_namespace(
        self, db_flavor: DBType | None = None, override: str | None = None
    ) -> str:
        """The database / graph / space this schema deploys into on *db_flavor*.

        ``metadata.name`` is a label; this is the identifier. See
        :func:`~graflo.architecture.schema.namespace.resolve_namespace` for the
        precedence (override, ``db_profile.target_namespace``, sanitized name).
        """
        return resolve_namespace(self, db_flavor, override)

    def reserved_fields(self) -> frozenset[str]:
        """Names of every reserved field, on any vertex or edge type."""
        core = self.core_schema
        return frozenset(
            field.name
            for fields in (
                *(vertex.properties for vertex in core.vertex_config.vertices),
                *(edge.properties for edge in core.edge_config.values()),
            )
            for field in fields
            if field.reserved
        )

    def _check_reserved_names(self) -> None:
        """Refuse a field name that is reserved on one type and readable on another.

        A read guard and the writer's stamp address a reserved field by name, so
        a readable field of the same name elsewhere would be one any producer
        could set and the guard would trust.

        Raises:
            ValueError: A name declared both reserved and readable.
        """
        core = self.core_schema
        owners: dict[str, tuple[list[str], list[str]]] = {}
        typed = [
            *(
                (f"vertex {vertex.name!r}", vertex.properties)
                for vertex in core.vertex_config.vertices
            ),
            *(
                (f"edge {edge_id}", edge.properties)
                for edge_id, edge in core.edge_config.items()
            ),
        ]
        for owner, fields in typed:
            for field in fields:
                reserved, readable = owners.setdefault(field.name, ([], []))
                (reserved if field.reserved else readable).append(owner)
        for name, (reserved, readable) in sorted(owners.items()):
            if reserved and readable:
                raise ValueError(
                    f"field {name!r} is reserved on {', '.join(reserved)} but "
                    f"readable on {', '.join(readable)}; declare it reserved "
                    "everywhere or rename one of them"
                )

    def remove_disconnected_vertices(self) -> set[str]:
        return self.core_schema.remove_disconnected_vertices()

    def resolve_db_aware(self, db_flavor: DBType | None = None) -> SchemaDBAware:
        """Build DB-aware runtime wrappers for *db_flavor*.

        Non-mutating: when *db_flavor* differs from the authored profile, the
        wrappers are built over a copy. This used to assign onto
        ``self.db_profile``, which made the schema's flavor a function of
        whoever resolved it last — fine while resolution only ever happened once
        per ingest, wrong as soon as two readers want two different targets from
        one shared ``Schema``.
        """
        from .db_aware import (
            EdgeConfigDBAware,
            SchemaDBAware,
            VertexConfigDBAware,
        )

        profile = self.db_profile
        if db_flavor is not None and profile.db_flavor != db_flavor:
            profile = profile.model_copy(deep=True)
            profile.db_flavor = db_flavor

        vertex_db = VertexConfigDBAware(self.core_schema.vertex_config, profile)
        edge_db = EdgeConfigDBAware(self.core_schema.edge_config, vertex_db, profile)
        vertex_db.compile_secondary_identity_indexes()
        edge_db.compile_identity_indexes()
        return SchemaDBAware(
            vertex_config=vertex_db,
            edge_config=edge_db,
            db_profile=profile,
        )

    @staticmethod
    def _slug_filename_token(token: str) -> str:
        """Normalize arbitrary token into filename-safe slug."""
        return slugify(token, fallback="schema")

    def default_dump_filename(self) -> str:
        """Return default schema dump filename: <name>-<version>.yaml."""
        schema_name = self._slug_filename_token(self.metadata.name)
        version = (
            self.metadata.version
            if self.metadata.version is not None
            else "unversioned"
        )
        schema_version = self._slug_filename_token(version)
        return f"{schema_name}-{schema_version}.yaml"

    def dump(
        self,
        path: str | pathlib.Path | None = None,
        *,
        exclude_defaults: bool = True,
    ) -> pathlib.Path:
        """Dump schema YAML to path, excluding defaults by default.

        If path is omitted, writes into current working directory using
        `<schema_name>-<version>.yaml`.
        """
        if path is None:
            target_path = pathlib.Path.cwd() / self.default_dump_filename()
        else:
            target_path = pathlib.Path(path)
            if target_path.is_dir():
                target_path = target_path / self.default_dump_filename()

        from graflo.architecture.evolution.layout import layout_payload

        if exclude_defaults:
            payload = self.to_minimal_canonical_dict()
        else:
            payload = self.to_dict(skip_defaults=False)
        payload = layout_payload(self, payload)
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_text(
            yaml.safe_dump(
                payload,
                default_flow_style=False,
                sort_keys=False,
                allow_unicode=True,
            ),
            encoding="utf-8",
        )
        return target_path
