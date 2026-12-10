"""Configuration for a graph-tables store as a target or source database."""

from __future__ import annotations

from pathlib import Path, PurePosixPath
from typing import ClassVar, Literal

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from graflo.connections.abilities import ConnectionAbility
from graflo.connections.onto import DBConfig
from graflo.connections.sources import FilesConnConfig
from graflo.onto import DBType


class GraphTablesConfig(DBConfig):
    """A graph-tables store: versioned Parquet tables in a directory or under ``s3://``.

    Each run of writes into it commits one version; reads see the latest one.
    """

    model_config = SettingsConfigDict(
        env_prefix="GRAPH_TABLES_",
        case_sensitive=False,
    )

    db_type: Literal[DBType.GRAPH_TABLES] = DBType.GRAPH_TABLES  # ty: ignore[incompatible-mutable-override]
    abilities: ClassVar[frozenset[ConnectionAbility]] = frozenset(
        {ConnectionAbility.READ_GRAPH, ConnectionAbility.WRITE_GRAPH}
    )

    root: str | Path | FilesConnConfig = Field(
        ...,
        description=(
            "The store: a local directory, an s3:// URL (credentials from the "
            "environment), or a files connection naming the endpoint and keys."
        ),
    )
    staging_dir: Path | None = Field(
        default=None,
        description=(
            "Where a run stages its writes before committing them. By default "
            "runs/<id> under a local root, and a temporary directory for s3://."
        ),
    )

    lease_seconds: float = Field(
        default=300.0,
        gt=0,
        description=(
            "The term of a run's lease on the store. A run renews it every "
            "third of the term; a run that stops renewing loses it, and "
            "another run may then take the store."
        ),
    )

    def _get_default_port(self) -> int:
        return 0

    def _get_effective_database(self) -> str | None:
        return None

    def _get_effective_schema(self) -> str | None:
        root = self.root.root if isinstance(self.root, FilesConnConfig) else self.root
        return PurePosixPath(str(root).rstrip("/")).name or None

    @classmethod
    def from_docker_env(cls, docker_dir: str | Path | None = None) -> GraphTablesConfig:
        raise NotImplementedError(
            "a graph-tables store has no docker service; give its root instead"
        )
