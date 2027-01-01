"""HydraDB connection: Bolt, integer node ids, and the 0.6.0 Cypher subset.

HydraDB stores a labeled property graph on object storage and speaks Bolt.
Node ids are non-negative integers, so this backend hashes each vertex type
plus its identity to a stable integer and keeps the original identity on the
node. Writes use auto-commit ``session.run``. Batches are at most 1024 rows.
HydraDB builds no schema indexes; the index methods record nothing and emit
no ``CREATE INDEX`` or ``CREATE CONSTRAINT``.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, LiteralString, cast

from suthing import batched

from graflo.architecture.graph_types import EdgeDirection, GraphContainer
from graflo.architecture.schema import Schema
from graflo.architecture.schema.edge import Edge
from graflo.architecture.schema.vertex import VertexConfig
from graflo.connections.hydradb import DEFAULT_HYDRADB_USERNAME, HydraDBConfig
from graflo.db.aggregation import (
    KEY,
    VALUE,
    aggregation_result,
    check_aggregation,
    cypher_aggregation_return,
)
from graflo.db.conn import (
    DEFAULT_DELETE_CHUNK_SIZE,
    Connection,
    NamespaceNotFoundError,
    SchemaExistsError,
    consume_insert_edges_kwargs,
    deletable_docs,
    deletable_endpoints,
)
from graflo.db.cypher import cypher_name, cypher_rel_pattern
from graflo.db.graph_introspection import GraphSchemaInferencer
from graflo.db.hydradb.values import (
    BATCH_LIMIT,
    CATALOG_LABEL,
    INTERNAL_PROPERTIES,
    canonical_identity,
    convert_properties,
    convert_value,
    relationship_hydra_id,
    restore_document,
    vertex_hydra_id,
)
from graflo.db.property_type_support import assert_schema_supported
from graflo.filter.onto import (
    BoundParams,
    FilterExpression,
    parse_filter_expression,
    render_conjunct,
)
from graflo.onto import AggregationType, DBType
from graflo.util.extras import lazy_module

if TYPE_CHECKING:
    import neo4j as _neo4j
else:
    _neo4j = lazy_module("neo4j", "hydradb")

logger = logging.getLogger(__name__)

Rows = list[dict[str, Any]]


def _rewrite_id_property(name: str) -> str:
    """Map a GraFlo ``id`` filter onto the stored original identity."""
    return "_graflo_orig_id" if name == "id" else name


class HydraDBConnection(Connection):
    """Connection to one HydraDB graph over Bolt.

    Attributes:
        flavor: Database flavor identifier (HYDRADB).
        config: Connection configuration; ``database`` is the graph id.
    """

    flavor = DBType.HYDRADB
    supports_graph_export = True
    supports_schema_introspection = True
    supports_schema_extend = True
    supports_instance_delete = True
    supports_scoped_delete = True
    schema_introspection_is_sampled = True
    elements_per_statement = BATCH_LIMIT

    def __init__(self, config: HydraDBConfig):
        """Open a Bolt driver to the HydraDB node *config* names.

        Args:
            config: URI, token and graph id.

        Raises:
            MissingExtraError: The ``hydradb`` extra is not installed.
            ValueError: The config has no URI or no token.
        """
        super().__init__()
        self.config = config
        if not config.uri:
            raise ValueError("HydraDB connection requires a URI")
        if not config.password:
            raise ValueError("HydraDB connection requires a token as the password")
        username = config.username or DEFAULT_HYDRADB_USERNAME
        self._driver = _neo4j.GraphDatabase.driver(
            uri=config.uri, auth=(username, config.password)
        )
        self._database = config.database or "default"
        self.conn = self._driver.session(database=self._database)

    def execute(self, query: str, **kwargs: Any) -> Any:
        """Run one Cypher statement and return the driver result.

        Args:
            query: Cypher text.
            **kwargs: Query parameters.
        """
        return self.conn.run(cast(LiteralString, query), **kwargs)

    def close(self) -> None:
        """Close the session and the driver."""
        try:
            self.conn.close()
        finally:
            self._driver.close()

    def _rows(self, query: str, params: dict[str, Any] | None = None) -> Rows:
        result = self.conn.run(cast(LiteralString, query), **(params or {}))
        return [dict(record) for record in result]

    def _run(self, query: str, params: dict[str, Any] | None = None) -> None:
        self.conn.run(cast(LiteralString, query), **(params or {})).consume()

    # -- namespace and schema --------------------------------------------------

    def create_database(self, name: str) -> None:
        """Use graph *name* when this node already serves it.

        A local HydraDB node serves one graph id. Creating another graph is
        not part of the documented Bolt surface, so a missing name is left
        for :meth:`ensure_target_namespace` to refuse.
        """
        self._database = name or self._database

    def delete_database(self, name: str) -> None:
        """Remove every node of the current graph. *name* is unused."""
        self._clear_graph()

    def _resolve_graph_name(self, schema: Schema) -> str:
        return self.config.database or schema.effective_namespace(DBType.HYDRADB)

    def ensure_target_namespace(self, schema: Schema, *, create: bool) -> None:
        """Open the graph id *schema* or the config names.

        Raises:
            NamespaceNotFoundError: The node does not serve that graph id.
        """
        name = self._resolve_graph_name(schema) or "default"
        try:
            session = self._driver.session(database=name)
            session.run("MATCH (n) RETURN count(n) AS c").consume()
            session.close()
        except Exception as error:
            if not create:
                raise NamespaceNotFoundError(
                    f"HydraDB graph '{name}' does not exist. "
                    "A local node serves the graph id it was started with."
                ) from error
            # A local node cannot create a second graph; keep the configured one
            # when the requested name is the default the node already serves.
            if name != (self.config.database or "default") and name != "default":
                raise NamespaceNotFoundError(
                    f"HydraDB graph '{name}' does not exist on this node."
                ) from error
            name = self.config.database or "default"
        if name != self._database:
            self.conn.close()
            self._database = name
            self.config.database = name
            self.conn = self._driver.session(database=name)

    def _user_node_count(self) -> int:
        rows = self._rows("MATCH (n) RETURN count(n) AS c")
        total = int(rows[0]["c"]) if rows else 0
        catalog = self._rows(
            f"MATCH (n:{cypher_name(CATALOG_LABEL)}) RETURN count(n) AS c"
        )
        catalog_n = int(catalog[0]["c"]) if catalog else 0
        return max(total - catalog_n, 0)

    def apply_target_schema(
        self,
        schema: Schema,
        *,
        recreate: bool,
        create_namespace: bool = True,
    ) -> None:
        """Record that the schema is in use. HydraDB has no schema DDL.

        Raises:
            SchemaExistsError: The graph already holds user nodes and
                *recreate* is off.
        """
        assert_schema_supported(self.flavor, schema)
        self.report_edge_direction_support(schema)
        if self._user_node_count() > 0 and not recreate:
            raise SchemaExistsError(
                f"Schema/data already exists in HydraDB graph "
                f"'{self._resolve_graph_name(schema)}'. Set recreate_schema=True "
                "to replace, or use clear_data=True before ingestion."
            )
        if recreate:
            self._clear_graph()
        self.define_schema(schema)

    def define_schema(self, schema: Schema) -> None:
        """Validate the schema. Labels and relationship types need no DDL."""
        assert_schema_supported(self.flavor, schema)

    def define_vertex_indexes(
        self, vertex_config: VertexConfig, schema: Schema | None = None
    ) -> None:
        """Build nothing: HydraDB has no schema indexes."""
        logger.info("HydraDB builds no vertex indexes; lookups scan by property")

    def define_edge_indexes(
        self, edges: list[Edge], schema: Schema | None = None
    ) -> None:
        """Build nothing: HydraDB has no schema indexes."""
        logger.info("HydraDB builds no edge indexes")

    def delete_graph_structure(
        self,
        vertex_types: tuple[str, ...] | list[str] = (),
        graph_names: tuple[str, ...] | list[str] = (),
        delete_all: bool = False,
    ) -> None:
        """Delete nodes of *vertex_types*, or every user node when *delete_all*."""
        if vertex_types:
            for label in vertex_types:
                self._run(f"MATCH (n:{cypher_name(label)}) DETACH DELETE n")
            return
        if delete_all or graph_names:
            self._clear_graph()

    def clear_data(self, schema: Schema) -> None:
        """Delete the nodes of the schema's labels."""
        vc = schema.resolve_db_aware(DBType.HYDRADB).vertex_config
        labels = tuple(vc.vertex_dbname(v) for v in vc.vertex_set)
        if labels:
            self.delete_graph_structure(vertex_types=labels)

    def _catalog_labels(self) -> list[str]:
        rows = self._rows(
            f"MATCH (n:{cypher_name(CATALOG_LABEL)}) RETURN n.name AS name"
        )
        return [str(row["name"]) for row in rows if row.get("name")]

    def _remember_label(self, label: str) -> None:
        hid = vertex_hydra_id(CATALOG_LABEL, {"name": label}, ("name",))
        self._run(
            "UNWIND $rows AS row MERGE (n {id: row.id}) "
            f"SET n:{cypher_name(CATALOG_LABEL)}, n.name = row.name",
            {"rows": [{"id": hid, "name": label}]},
        )

    def _clear_graph(self) -> None:
        for label in self._catalog_labels():
            self._run(f"MATCH (n:{cypher_name(label)}) DETACH DELETE n")
        self._run(f"MATCH (n:{cypher_name(CATALOG_LABEL)}) DETACH DELETE n")

    # -- writes ----------------------------------------------------------------

    def upsert_docs_batch(
        self,
        docs: list[dict[str, Any]],
        class_name: str,
        match_keys: list[str] | tuple[str, ...],
        **kwargs: Any,
    ) -> None:
        """MERGE each document on its hashed id and SET its properties.

        Args:
            docs: Documents to upsert.
            class_name: Label to upsert into.
            match_keys: Identity properties hashed into the HydraDB id.
            **kwargs: ``dry`` builds the rows and writes nothing.
        """
        dry = bool(kwargs.pop("dry", False))
        if not docs:
            return
        keys = tuple(match_keys)
        prepared = [self._prepare_vertex(doc, class_name, keys) for doc in docs]
        if dry:
            return
        self._remember_label(class_name)
        scalars: list[dict[str, Any]] = []
        lists: list[dict[str, Any]] = []
        for row in prepared:
            if any(isinstance(v, list) for k, v in row.items() if k != "id"):
                lists.append(row)
            else:
                scalars.append(row)
        for chunk in batched(scalars, BATCH_LIMIT):
            self._upsert_scalar_rows(class_name, list(chunk))
        for row in lists:
            self._upsert_row_with_lists(class_name, row)

    def _prepare_vertex(
        self, doc: dict[str, Any], class_name: str, match_keys: tuple[str, ...]
    ) -> dict[str, Any]:
        converted = convert_properties(doc)
        hid = vertex_hydra_id(class_name, converted, match_keys)
        key = canonical_identity(class_name, converted, match_keys)
        row = {k: v for k, v in converted.items() if v is not None}
        orig_id = row.pop("id", None)
        row["id"] = hid
        row["_graflo_key"] = key
        if orig_id is not None:
            row["_graflo_orig_id"] = convert_value(orig_id, field="id")
        addr = None
        for field in match_keys:
            if converted.get(field) is not None:
                addr = str(converted[field])
                break
        if addr is not None:
            row["_graflo_addr"] = addr
        return row

    def _upsert_scalar_rows(self, class_name: str, rows: list[dict[str, Any]]) -> None:
        groups: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            fields = tuple(sorted(k for k in row if k != "id"))
            groups[fields].append(row)
        label = cypher_name(class_name)
        for fields, group in groups.items():
            sets = [f"n:{label}"] + [
                f"n.{cypher_name(field)} = row.{cypher_name(field)}" for field in fields
            ]
            query = (
                "UNWIND $rows AS row MERGE (n {id: row.id}) SET " + ", ".join(sets)
            )
            self._run(query, {"rows": group})

    def _upsert_row_with_lists(self, class_name: str, row: dict[str, Any]) -> None:
        hid = row["id"]
        self._run("MERGE (n {id: $id})", {"id": hid})
        label = cypher_name(class_name)
        assignments = [f"n:{label}"]
        params: dict[str, Any] = {"id": hid}
        for i, (key, value) in enumerate(row.items()):
            if key == "id":
                continue
            pname = f"p{i}"
            assignments.append(f"n.{cypher_name(key)} = ${pname}")
            params[pname] = value
        self._run(
            "MATCH (n {id: $id}) SET " + ", ".join(assignments),
            params,
        )

    def insert_edges_batch(
        self,
        docs_edges: list[list[dict[str, Any]]] | list[Any] | None,
        source_class: str,
        target_class: str,
        relation_name: str,
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        filter_uniques: bool = True,
        head: int | None = None,
        **kwargs: Any,
    ) -> int | None:
        """MERGE relationships between vertices matched on their hashed ids.

        Returns:
            The number of rows whose source or target matched no stored vertex.
        """
        opts = consume_insert_edges_kwargs(kwargs)
        rows = list(docs_edges or [])
        if head is not None:
            rows = rows[:head]
        merge_props: tuple[str, ...] = tuple(opts.relationship_merge_properties or ())
        prepared: list[dict[str, Any]] = []
        unmatched = 0
        source_ids = self._existing_ids(source_class)
        target_ids = self._existing_ids(target_class)
        for row in rows:
            source_doc = row[0]
            target_doc = row[1]
            props = convert_properties(row[2]) if len(row) > 2 and row[2] else {}
            src = vertex_hydra_id(source_class, source_doc, match_keys_source)
            dst = vertex_hydra_id(target_class, target_doc, match_keys_target)
            if src not in source_ids or dst not in target_ids:
                unmatched += 1
                continue
            rid = relationship_hydra_id(
                relation_name, src, dst, props, merge_props
            )
            item: dict[str, Any] = {"src": src, "dst": dst, "rid": rid}
            for key, value in props.items():
                if value is None or key in {"id", "src", "dst", "rid"}:
                    continue
                if isinstance(value, list):
                    item[f"list_{key}"] = value
                else:
                    item[key] = value
            prepared.append(item)
        if opts.dry:
            return unmatched
        rel = cypher_name(relation_name)
        src_l = cypher_name(source_class)
        dst_l = cypher_name(target_class)
        scalar_rows = [
            {k: v for k, v in item.items() if not k.startswith("list_")}
            for item in prepared
        ]
        groups: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
        for item in scalar_rows:
            fields = tuple(sorted(k for k in item if k not in {"src", "dst", "rid"}))
            groups[fields].append(item)
        for fields, group in groups.items():
            for chunk in batched(group, BATCH_LIMIT):
                sets = [
                    f"r.{cypher_name(field)} = row.{cypher_name(field)}"
                    for field in fields
                ]
                set_clause = (" SET " + ", ".join(sets)) if sets else ""
                query = (
                    "UNWIND $rows AS row "
                    f"MATCH (s:{src_l} {{id: row.src}}), (d:{dst_l} {{id: row.dst}}) "
                    f"MERGE (s)-[r:{rel} {{id: row.rid}}]->(d){set_clause}"
                )
                self._run(query, {"rows": list(chunk)})
        for item in prepared:
            list_fields = {
                key[5:]: value for key, value in item.items() if key.startswith("list_")
            }
            if not list_fields:
                continue
            params: dict[str, Any] = {"rid": item["rid"]}
            assignments = []
            for i, (key, value) in enumerate(list_fields.items()):
                pname = f"p{i}"
                assignments.append(f"r.{cypher_name(key)} = ${pname}")
                params[pname] = value
            self._run(
                f"MATCH ()-[r:{rel} {{id: $rid}}]->() SET " + ", ".join(assignments),
                params,
            )
        return unmatched

    def _existing_ids(self, class_name: str) -> set[int]:
        rows = self._rows(
            f"MATCH (n:{cypher_name(class_name)}) RETURN n.id AS id"
        )
        return {int(row["id"]) for row in rows if row.get("id") is not None}

    # -- reads -----------------------------------------------------------------

    def fetch_docs(
        self,
        class_name: str,
        filters: FilterExpression | list[Any] | dict[str, Any] | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        *,
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Nodes of a label, optionally filtered, projected and limited."""
        params = BoundParams(self.expression_flavor())
        where = ""
        if filters is not None:
            expression = parse_filter_expression(filters)
            rendered = expression(doc_name="n", kind=params.kind, params=params)
            if not isinstance(rendered, str):
                raise TypeError("HydraDB filters must render as Cypher text")
            rendered = rendered.replace("n.id", "n._graflo_orig_id")
            where = f"WHERE {rendered}"
        limit_clause = f"LIMIT {limit}" if isinstance(limit, int) else ""
        query = (
            f"MATCH (n:{cypher_name(class_name)}) {where} "
            f"RETURN properties(n) AS n {limit_clause}"
        )
        docs = [restore_document(row["n"]) for row in self._rows(query, params.values)]
        if return_keys is not None:
            docs = [{k: doc[k] for k in return_keys if k in doc} for doc in docs]
        return docs

    def fetch_edges(
        self,
        from_type: str,
        from_id: str,
        edge_type: str | None = None,
        to_type: str | None = None,
        to_id: str | None = None,
        filters: list[Any] | dict[str, Any] | None = None,
        limit: int | None = None,
        return_keys: list[str] | None = None,
        unset_keys: list[str] | None = None,
        direction: EdgeDirection = EdgeDirection.OUT,
        *,
        from_key: str = "id",
        to_key: str = "id",
        timeout_s: float | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """Relationships at a vertex, with ``_from`` and ``_to`` addresses."""
        src_prop = _rewrite_id_property(from_key)
        dst_prop = _rewrite_id_property(to_key)
        params: dict[str, Any] = {"from_id": from_id, "from_addr": str(from_id)}
        pattern = cypher_rel_pattern(edge_type, direction)
        target = f"(target:{cypher_name(to_type)})" if to_type else "(target)"
        conditions = [
            f"(source.{cypher_name(src_prop)} = $from_id OR source._graflo_addr = $from_addr)"
        ]
        if to_id:
            conditions.append(
                f"(target.{cypher_name(dst_prop)} = $to_id OR target._graflo_addr = $to_addr)"
            )
            params["to_id"] = to_id
            params["to_addr"] = str(to_id)
        if filters is not None:
            bound = BoundParams(self.expression_flavor())
            expression = parse_filter_expression(filters)
            conditions.append(
                render_conjunct(expression, doc_name="r", kind=bound.kind, params=bound)
            )
            params.update(bound.values)
        where = "WHERE " + " AND ".join(conditions)
        limit_clause = f"LIMIT {limit}" if limit else ""
        query = (
            f"MATCH (source:{cypher_name(from_type)}){pattern}{target} {where} "
            "RETURN properties(r) AS r, "
            "source._graflo_addr AS src, "
            "target._graflo_addr AS dst "
            f"{limit_clause}"
        )
        edges: list[dict[str, Any]] = []
        for row in self._rows(query, params):
            props = restore_document(row.get("r") or {})
            props.pop("id", None)
            if return_keys is not None:
                props = {k: props[k] for k in return_keys if k in props}
            props["_from"] = None if row.get("src") is None else str(row["src"])
            props["_to"] = None if row.get("dst") is None else str(row["dst"])
            edges.append(props)
        return edges

    def _aggregate(
        self,
        class_name: str,
        aggregation_function: AggregationType,
        discriminant: str | None = None,
        aggregated_field: str | None = None,
        filters: FilterExpression | list[Any] | dict[str, Any] | None = None,
        *,
        timeout_s: float | None = None,
    ) -> Any:
        function = check_aggregation(aggregation_function, aggregated_field)
        params = BoundParams(self.expression_flavor())
        where = ""
        if filters is not None:
            expression = parse_filter_expression(filters)
            rendered = expression(doc_name="n", kind=params.kind, params=params)
            if not isinstance(rendered, str):
                raise TypeError("HydraDB filters must render as Cypher text")
            rendered = rendered.replace("n.id", "n._graflo_orig_id")
            where = f" WHERE {rendered}"
        value = (
            f"n.{cypher_name(_rewrite_id_property(aggregated_field))}"
            if aggregated_field
            else None
        )
        key = (
            f"n.{cypher_name(_rewrite_id_property(discriminant))}"
            if discriminant
            else None
        )
        query = (
            f"MATCH (n:{cypher_name(str(class_name))}){where} "
            + cypher_aggregation_return(function, value, key)
        )
        rows = self._rows(query, params.values)
        return aggregation_result(
            function,
            [(row.get(KEY), row[VALUE]) for row in rows],
            grouped=discriminant is not None,
        )

    # -- deletes ---------------------------------------------------------------

    def delete_vertices(
        self,
        class_name: str,
        key_docs: list[dict[str, Any]],
        match_keys: tuple[str, ...],
        *,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove vertices and the relationships that touch them."""
        docs = deletable_docs(key_docs, match_keys)
        ids = [
            {"id": vertex_hydra_id(class_name, doc, match_keys)}
            for doc in docs
        ]
        size = min(chunk_size, BATCH_LIMIT)
        for chunk in batched(ids, size):
            self._run(
                "UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n",
                {"rows": list(chunk)},
            )

    def delete_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        endpoints: list[tuple[dict[str, Any], dict[str, Any]]],
        match_keys_source: tuple[str, ...],
        match_keys_target: tuple[str, ...],
        *,
        collection_name: str | None = None,
        chunk_size: int = DEFAULT_DELETE_CHUNK_SIZE,
    ) -> None:
        """Remove the relationships of one type between the given endpoint pairs."""
        pairs = deletable_endpoints(endpoints, match_keys_source, match_keys_target)
        rel = f":{cypher_name(relation_name)}" if relation_name else ""
        for source, target in pairs:
            src = vertex_hydra_id(source_class, source, match_keys_source)
            dst = vertex_hydra_id(target_class, target, match_keys_target)
            self._run(
                f"MATCH (s:{cypher_name(source_class)} {{id: $src}})"
                f"-[r{rel}]->(d:{cypher_name(target_class)} {{id: $dst}}) "
                "DELETE r",
                {"src": src, "dst": dst},
            )

    def delete_scoped_vertices(self, class_name: str, field: str, value: Any) -> None:
        """Remove vertices whose *field* equals *value*, with their edges."""
        prop = _rewrite_id_property(field)
        self._run(
            f"MATCH (n:{cypher_name(class_name)}) "
            f"WHERE n.{cypher_name(prop)} = $scope DETACH DELETE n",
            {"scope": convert_value(value, field=field)},
        )

    def delete_scoped_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        field: str,
        value: Any,
        *,
        collection_name: str | None = None,
    ) -> None:
        """Remove relationships of one type whose *field* equals *value*."""
        rel = f":{cypher_name(relation_name)}" if relation_name else ""
        self._run(
            f"MATCH (s:{cypher_name(source_class)})-[r{rel}]->"
            f"(t:{cypher_name(target_class)}) "
            f"WHERE r.{cypher_name(field)} = $scope DELETE r",
            {"scope": convert_value(value, field=field)},
        )

    # -- export and introspection ---------------------------------------------

    def fetch_all_docs(
        self,
        class_name: str,
        *,
        limit: int | None = None,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Every node of a label."""
        return self.fetch_docs(class_name, limit=limit)

    def fetch_all_edges(
        self,
        source_class: str,
        target_class: str,
        relation_name: str | None,
        *,
        match_keys_source: tuple[str, ...] | None = None,
        match_keys_target: tuple[str, ...] | None = None,
        limit: int | None = None,
        collection_name: str | None = None,
    ) -> list[list[dict[str, Any]]]:
        """Every relationship between two labels, as ``[source, target, properties]``."""
        rel = f":{cypher_name(relation_name)}" if relation_name else ""
        limit_clause = f"LIMIT {limit}" if limit is not None else ""
        query = (
            f"MATCH (source:{cypher_name(source_class)})"
            f"-[r{rel}]->(target:{cypher_name(target_class)}) "
            "RETURN properties(source) AS s, properties(target) AS t, "
            f"properties(r) AS r {limit_clause}"
        )
        rows = []
        for row in self._rows(query):
            props = restore_document(row.get("r") or {})
            props.pop("id", None)
            rows.append(
                [
                    restore_document(row.get("s") or {}),
                    restore_document(row.get("t") or {}),
                    props,
                ]
            )
        return rows

    def introspect_graph_schema(
        self,
        schema_name: str | None = None,
        *,
        sample_limit: int = 100,
    ) -> Schema:
        """Infer a Schema by sampling labels recorded in the catalog."""
        from graflo.db.graph_introspection import (
            GraphEdgeIntrospection,
            GraphIntrospectionResult,
            GraphVertexIntrospection,
            infer_identity_properties,
        )

        name = schema_name or self.config.database or "hydradb"
        vertices: list[GraphVertexIntrospection] = []
        labels = [
            label
            for label in self._catalog_labels()
            if label != CATALOG_LABEL
        ]
        if not labels:
            labels = self._scan_labels()
        for label in labels:
            props: set[str] = set()
            rows = self._rows(
                f"MATCH (n:{cypher_name(label)}) RETURN properties(n) AS p "
                f"LIMIT {int(sample_limit)}"
            )
            for row in rows:
                props.update(restore_document(row.get("p") or {}).keys())
            properties = sorted(props)
            vertices.append(
                GraphVertexIntrospection(
                    name=label,
                    properties=properties,
                    identity=infer_identity_properties(properties),
                )
            )
        edges: list[GraphEdgeIntrospection] = []
        seen: set[tuple[str, str, str | None]] = set()
        for source in labels:
            for target in labels:
                rows = self._rows(
                    f"MATCH (a:{cypher_name(source)})-[r]->(b:{cypher_name(target)}) "
                    "RETURN type(r) AS relation, properties(r) AS p "
                    f"LIMIT {int(sample_limit)}"
                )
                by_rel: dict[str | None, set[str]] = defaultdict(set)
                for row in rows:
                    rel = row.get("relation")
                    edge_props = restore_document(row.get("p") or {})
                    edge_props.pop("id", None)
                    by_rel[rel].update(edge_props)
                for rel, prop_names in by_rel.items():
                    key = (source, target, rel)
                    if key in seen:
                        continue
                    seen.add(key)
                    edges.append(
                        GraphEdgeIntrospection(
                            source=source,
                            target=target,
                            relation=rel,
                            properties=sorted(prop_names),
                        )
                    )
        introspection = GraphIntrospectionResult(
            name=name, vertices=vertices, edges=edges, sample_limit=sample_limit
        )
        return GraphSchemaInferencer(db_flavor=DBType.HYDRADB).infer_schema(
            introspection, schema_name=name
        )

    def _scan_labels(self) -> list[str]:
        rows = self._rows("MATCH (n) RETURN labels(n) AS l")
        found: set[str] = set()
        for row in rows:
            for label in row.get("l") or []:
                if label != CATALOG_LABEL:
                    found.add(str(label))
        return sorted(found)

    def edge_relations(
        self,
        source_class: str,
        target_class: str,
        *,
        collection_name: str | None = None,
    ) -> list[str | None]:
        """Relationship types stored between two labels, sorted."""
        rows = self._rows(
            f"MATCH (a:{cypher_name(source_class)})-[r]->(b:{cypher_name(target_class)}) "
            "RETURN DISTINCT type(r) AS relation"
        )
        names = [row.get("relation") for row in rows]
        found: list[str | None] = [str(n) for n in sorted({str(n) for n in names if n is not None})]
        return found
