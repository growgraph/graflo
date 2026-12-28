"""An index of what a lake holds, as a graph-tables store in the provenance aspect's types.

Each **entry** is a ``SourceRecord`` keyed by ``source_record_id``: the hash
and lake address of its current version, and when it was last read. Each
**activity** is an ``Activity`` (a run, a read inside it, a render), with
``isPartOf`` its parent; ``wasGeneratedBy`` names the activity that wrote an
entry's current version. An entry read again unchanged moves only its own
columns; its ``wasGeneratedBy`` stays.

The index answers "is it new" for a writer: :meth:`LakeIndex.held` gives the
hash and address the index holds, so an unchanged payload keeps its address
and is not written again. A writer adds its own typed columns to the base
manifest with :func:`index_manifest` and gives the entry keys its own layout.

Needs the ``bulk`` extra.
"""

from __future__ import annotations

from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.evolution.aspects.iris import (
    DCTERMS_IS_PART_OF,
    PROV_ACTIVITY,
    PROV_ENDED_AT,
    PROV_ENTITY,
    PROV_GENERATED_AT,
    PROV_STARTED_AT,
    PROV_WAS_GENERATED_BY,
)
from graflo.architecture.evolution.aspects.provenance.vocabulary import (
    ACTIVITY,
    ACTIVITY_ID,
    ACTIVITY_KIND,
    CONTENT_HASH,
    ENDED_AT,
    GENERATED_BY,
    LAKE_KEY,
    LAKE_POINTER,
    MEDIA_TYPE,
    RETRIEVED_AT,
    SOURCE_RECORD,
    SOURCE_RECORD_ID,
    SOURCE_URI,
    STARTED_AT,
    WRITTEN_AT,
)
from graflo.architecture.schema.vertex import (
    Property,
    PropertySemantics,
    PropertyType,
)

if TYPE_CHECKING:
    from graflo.connections.graph_tables import GraphTablesConfig

PART_OF = "isPartOf"
#: The row field naming an activity's parent, and the entry row field naming
#: the activity that wrote it; neither is a column.
PART_OF_FIELD = "part_of"
GENERATED_BY_FIELD = "generated_by"
#: The index manifest's push resources.
ACTIVITIES = "activities"
ENTRIES = "entries"


# The base columns are the index's own, not the aspect's: a store on disk has
# them, so a property the aspect gains must not change its tables.
_ENTRY_COLUMNS = (
    Property(name=SOURCE_RECORD_ID, type=PropertyType.STRING),
    Property(name=SOURCE_URI, type=PropertyType.STRING),
    Property(name=MEDIA_TYPE, type=PropertyType.STRING),
    Property(name=CONTENT_HASH, type=PropertyType.STRING),
    Property(
        name=WRITTEN_AT,
        type=PropertyType.DATETIME,
        semantics=PropertySemantics(iri=PROV_GENERATED_AT),
    ),
    Property(name=RETRIEVED_AT, type=PropertyType.DATETIME),
    Property(name=LAKE_KEY, type=PropertyType.STRING),
    Property(name=LAKE_POINTER, type=PropertyType.STRING),
)
_ACTIVITY_COLUMNS = (
    Property(name=ACTIVITY_ID, type=PropertyType.STRING),
    Property(name=ACTIVITY_KIND, type=PropertyType.STRING),
    Property(
        name=STARTED_AT,
        type=PropertyType.DATETIME,
        semantics=PropertySemantics(iri=PROV_STARTED_AT),
    ),
    Property(
        name=ENDED_AT,
        type=PropertyType.DATETIME,
        semantics=PropertySemantics(iri=PROV_ENDED_AT),
    ),
)


def _columns(
    vertex: str, base: Sequence[Property], extra: Sequence[Property]
) -> list[dict[str, Any]]:
    clash = sorted({p.name for p in base} & {p.name for p in extra})
    if clash:
        raise ValueError(f"{vertex} already has {clash}")
    return [p.model_dump(mode="json", exclude_defaults=True) for p in [*base, *extra]]


def index_manifest(
    *, activity: Sequence[Property] = (), entry: Sequence[Property] = ()
) -> GraphManifest:
    """The index manifest: the base, plus a writer's own *activity* and *entry* columns.

    Each column is added to its vertex and mapped by name in its resource.

    Raises:
        ValueError: A column is already in the base.
    """
    activities = _columns(ACTIVITY, _ACTIVITY_COLUMNS, activity)
    entries = _columns(SOURCE_RECORD, _ENTRY_COLUMNS, entry)
    config: dict[str, Any] = {
        "schema": {
            "metadata": {
                "name": "lake_index",
                "version": "1.0.0",
                "description": "What a lake holds, and the activities that wrote it.",
            },
            "core_schema": {
                "vertex_config": {
                    "vertices": [
                        {
                            "name": SOURCE_RECORD,
                            "description": "One payload the lake holds: its current "
                            "version's hash and address, and when it was last read.",
                            "semantics": {
                                "iri": PROV_ENTITY,
                                "exact_match": [PROV_ENTITY],
                            },
                            "properties": entries,
                            "identity": [SOURCE_RECORD_ID],
                        },
                        {
                            "name": ACTIVITY,
                            "description": "A run, or a step inside one; "
                            "`ended_at` is set once it is done.",
                            "semantics": {
                                "iri": PROV_ACTIVITY,
                                "exact_match": [PROV_ACTIVITY],
                            },
                            "properties": activities,
                            "identity": [ACTIVITY_ID],
                        },
                    ]
                },
                "edge_config": {
                    "edges": [
                        {
                            "source": SOURCE_RECORD,
                            "target": ACTIVITY,
                            "relation": GENERATED_BY,
                            "description": "The activity that wrote the "
                            "current version.",
                            "merge": "replace",
                            "semantics": {
                                "iri": PROV_WAS_GENERATED_BY,
                                "exact_match": [PROV_WAS_GENERATED_BY],
                            },
                        },
                        {
                            "source": ACTIVITY,
                            "target": ACTIVITY,
                            "relation": PART_OF,
                            "description": "The activity a step belongs to.",
                            "merge": "replace",
                            "semantics": {
                                "iri": DCTERMS_IS_PART_OF,
                                "exact_match": [DCTERMS_IS_PART_OF],
                            },
                        },
                    ]
                },
            },
        },
        "ingestion_model": {
            "resources": [
                {
                    "name": ACTIVITIES,
                    "pipeline": [
                        {
                            "vertex": ACTIVITY,
                            "role": "self",
                            "from": {c["name"]: c["name"] for c in activities},
                        },
                        {
                            "vertex": ACTIVITY,
                            "role": "parent",
                            "from": {ACTIVITY_ID: PART_OF_FIELD},
                            "lookup_only": True,
                            "identity_optional": True,
                        },
                        {
                            "edge": {
                                "from": ACTIVITY,
                                "to": ACTIVITY,
                                "relation": PART_OF,
                                "match_source": "self",
                                "match_target": "parent",
                            }
                        },
                    ],
                },
                {
                    "name": ENTRIES,
                    "pipeline": [
                        {
                            "vertex": SOURCE_RECORD,
                            "from": {c["name"]: c["name"] for c in entries},
                        },
                        {
                            "vertex": ACTIVITY,
                            "from": {ACTIVITY_ID: GENERATED_BY_FIELD},
                            "lookup_only": True,
                            "identity_optional": True,
                        },
                        {
                            "edge": {
                                "from": SOURCE_RECORD,
                                "to": ACTIVITY,
                                "relation": GENERATED_BY,
                            }
                        },
                    ],
                },
            ]
        },
        "bindings": {
            "connectors": [
                {"name": ACTIVITIES, "kind": "push"},
                {"name": ENTRIES, "kind": "push"},
            ],
            "resource_connector": [
                {"resource": ACTIVITIES, "connector": ACTIVITIES},
                {"resource": ENTRIES, "connector": ENTRIES},
            ],
        },
    }
    manifest = GraphManifest.from_config(config)
    manifest.finish_init()
    return manifest


class LakeIndex:
    """One writer's hold on an index store; see :func:`open_index`."""

    def __init__(
        self,
        config: GraphTablesConfig,
        manifest: GraphManifest,
        db: Any,
        entries: dict[str, dict[str, Any]],
    ) -> None:
        self.config = config
        self.manifest = manifest
        self._db = db
        #: Per entry key, its row as the index holds it.
        self._entries = entries

    def held(self, key: str) -> tuple[str, str] | None:
        """``(hash, address)`` of entry *key*'s version the index holds, if any."""
        row = self._entries.get(key)
        if row is None or row.get(CONTENT_HASH) is None:
            return None
        return row[CONTENT_HASH], row[LAKE_KEY]

    def _cast(self, **rows: list[dict[str, Any]]) -> None:
        """Cast *rows*, per push resource, in one ingestion."""
        pushed = {name: found for name, found in rows.items() if found}
        if not pushed:
            return
        from graflo.hq.graph_engine import GraphEngine
        from graflo.hq.ingestion_parameters import IngestionParams
        from graflo.hq.registry_builder import RegistryBuilder

        params = IngestionParams(resources=sorted(pushed))
        registry = RegistryBuilder(
            self.manifest.require_schema(), self.manifest.require_ingestion_model()
        ).build(self.manifest.require_bindings(), params, pushed=pushed)
        GraphEngine().ingest(
            manifest=self.manifest,
            target_db_config=self.config,
            ingestion_params=params,
            data_source_registry=registry,
        )

    def activity(self, row: Mapping[str, Any]) -> None:
        """Cast one activity row (``part_of`` names its parent); kept at the next commit."""
        self._cast(**{ACTIVITIES: [dict(row)]})

    def commit(self) -> None:
        """Commit what was cast so far as one version and go on."""
        self._db.checkpoint_run()

    def record(
        self, activity: Mapping[str, Any], entries: Sequence[Mapping[str, Any]]
    ) -> set[str]:
        """Cast *activity* and the *entries* it read or wrote, and commit.

        An entry whose hash or address the index does not hold yet was
        generated by *activity*: its ``wasGeneratedBy`` moves there. Returns
        those entries' keys.
        """
        activity_id = activity[ACTIVITY_ID]
        rows: list[dict[str, Any]] = []
        generated: set[str] = set()
        for entry in entries:
            row = dict(entry)
            key = row[SOURCE_RECORD_ID]
            if self.held(key) != (row.get(CONTENT_HASH), row.get(LAKE_KEY)):
                row[GENERATED_BY_FIELD] = activity_id
                generated.add(key)
            rows.append(row)
        self._cast(**{ACTIVITIES: [dict(activity)], ENTRIES: rows})
        self.commit()
        for row in rows:
            row.pop(GENERATED_BY_FIELD, None)
            self._entries[row[SOURCE_RECORD_ID]] = row
        return generated

    def remap(self, moved: Mapping[str, str]) -> set[str]:
        """Point every entry at an address in *moved* to its new address, and commit.

        *moved* is what :meth:`graflo.lake.Lake.rewrite` returned. Only the
        address changes: the hash and ``wasGeneratedBy`` stay. Returns the
        keys of the entries remapped.
        """
        rows = [
            {**row, LAKE_KEY: moved[row[LAKE_KEY]]}
            for row in self._entries.values()
            if row.get(LAKE_KEY) in moved
        ]
        self._cast(**{ENTRIES: rows})
        self.commit()
        for row in rows:
            self._entries[row[SOURCE_RECORD_ID]] = row
        return {row[SOURCE_RECORD_ID] for row in rows}


def _columns_of(manifest: GraphManifest, vertex: str) -> list[str]:
    schema = manifest.require_schema()
    return [p.name for p in schema.core_schema.vertex_config[vertex].properties]


@contextmanager
def open_index(
    config: GraphTablesConfig, manifest: GraphManifest | None = None
) -> Generator[LakeIndex]:
    """Hold the index store at *config* for one writer; what it committed is kept if it raises.

    The store is written under *manifest*, the base :func:`index_manifest` by
    default. Uncommitted casts are committed when the block ends.

    Raises:
        graflo.hq.tables.lock.StoreLockedError: Another writer holds the store.
    """
    from graflo.db.manager import write_run

    manifest = manifest or index_manifest()
    names = _columns_of(manifest, SOURCE_RECORD)
    held = {
        doc[SOURCE_RECORD_ID]: {name: doc.get(name) for name in names}
        for doc in entries(config)
    }
    with write_run(config, manifest.require_schema()) as db:
        yield LakeIndex(config, manifest, db, held)


def _docs(config: GraphTablesConfig, vertex: str) -> list[dict[str, Any]]:
    from graflo.db.manager import ConnectionManager

    with ConnectionManager(connection_config=config) as db:
        return db.fetch_all_docs(vertex)


def _edges(
    config: GraphTablesConfig, source: str, target: str, relation: str
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    from graflo.db.manager import ConnectionManager

    with ConnectionManager(connection_config=config) as db:
        return [(s, t) for s, t, _ in db.fetch_all_edges(source, target, relation)]


def entries(config: GraphTablesConfig) -> list[dict[str, Any]]:
    """Every entry the index at *config* holds, as stored."""
    return _docs(config, SOURCE_RECORD)


def activities(config: GraphTablesConfig) -> list[dict[str, Any]]:
    """Every activity the index at *config* holds, as stored."""
    return _docs(config, ACTIVITY)


def generated(config: GraphTablesConfig) -> dict[str, str]:
    """Per entry key, the activity that wrote its current version."""
    return {
        entry[SOURCE_RECORD_ID]: activity[ACTIVITY_ID]
        for entry, activity in _edges(config, SOURCE_RECORD, ACTIVITY, GENERATED_BY)
    }


def parts(config: GraphTablesConfig) -> dict[str, str]:
    """Per activity with a parent, the parent's id."""
    return {
        child[ACTIVITY_ID]: parent[ACTIVITY_ID]
        for child, parent in _edges(config, ACTIVITY, ACTIVITY, PART_OF)
    }


__all__ = [
    "ACTIVITIES",
    "ENTRIES",
    "GENERATED_BY_FIELD",
    "PART_OF_FIELD",
    "LakeIndex",
    "activities",
    "entries",
    "generated",
    "index_manifest",
    "open_index",
    "parts",
]
