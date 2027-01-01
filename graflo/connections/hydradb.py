"""Configuration for a HydraDB graph node reached over Bolt."""

from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar, Literal
from urllib.parse import urlparse

from pydantic_settings import SettingsConfigDict

from graflo.connections.abilities import ConnectionAbility
from graflo.connections.env import docker_env
from graflo.connections.onto import DBConfig
from graflo.onto import DBType

#: Bolt username HydraDB accepts; any non-empty name works, and this is the
#: name the HydraDB docs use in their examples.
DEFAULT_HYDRADB_USERNAME = "neo4j"


class HydraDBConfig(DBConfig):
    """A HydraDB node: Bolt URI, token as password, graph id as ``database``.

    HydraDB speaks Bolt. Auth is any non-empty username and the node token as
    the password. ``database`` is the graph id, ``default`` on a local node.
    """

    model_config = SettingsConfigDict(
        env_prefix="HYDRADB_",
        case_sensitive=False,
    )

    db_type: Literal[DBType.HYDRADB] = DBType.HYDRADB  # ty: ignore[incompatible-mutable-override]
    abilities: ClassVar[frozenset[ConnectionAbility]] = frozenset(
        {ConnectionAbility.READ_GRAPH, ConnectionAbility.WRITE_GRAPH}
    )

    def _get_default_port(self) -> int:
        """Bolt port."""
        return 7687

    def _get_effective_database(self) -> str | None:
        """HydraDB has no separate database level above the graph."""
        return None

    def _get_effective_schema(self) -> str | None:
        """The graph id, stored in ``database``."""
        return self.database

    @classmethod
    def from_docker_env(cls, docker_dir: str | Path | None = None) -> HydraDBConfig:
        """Load HydraDB config from ``docker/hydradb/.env.example``.

        Args:
            docker_dir: Repository ``docker`` directory; the default is the
                checkout this package lives in.
        """
        env_vars = docker_env("hydradb", docker_dir)
        config_data: dict[str, Any] = {}
        hostname = env_vars.get("HYDRADB_HOST", "localhost")
        port = env_vars.get("HYDRADB_BOLT_PORT", "7687")
        if "HYDRADB_URI" in env_vars:
            config_data["uri"] = env_vars["HYDRADB_URI"]
        else:
            config_data["uri"] = f"bolt://{hostname}:{port}"
        config_data["username"] = env_vars.get(
            "HYDRADB_USERNAME", DEFAULT_HYDRADB_USERNAME
        )
        if "HYDRADB_TOKEN" in env_vars:
            config_data["password"] = env_vars["HYDRADB_TOKEN"]
        elif "HYDRADB_PASSWORD" in env_vars:
            config_data["password"] = env_vars["HYDRADB_PASSWORD"]
        config_data["database"] = env_vars.get("HYDRADB_DATABASE", "default")
        parsed = urlparse(config_data["uri"])
        if parsed.port is None and port:
            config_data["uri"] = f"bolt://{hostname}:{port}"
        return cls(**config_data)
