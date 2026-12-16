"""Step 9: preview a merge to see every refusal before running it."""

import yaml
from show_keys import table

from graflo import GraphManifest
from graflo.architecture.evolution import MergeManifestsOp, preview_merge

maintenance = GraphManifest.from_config(
    yaml.safe_load("""
schema:
    metadata: {name: maintenance, version: "1.0.0"}
    graph:
        vertex_config:
            vertices:
            -   name: Asset
                properties: [{name: asset_id, type: STRING}, serial_number, name]
                identity: [asset_id]
        edge_config: {edges: []}
ingestion_model:
    resources:
    -   name: assets
        pipeline:
        -   vertex: Asset
""")
)

sensors = GraphManifest.from_config(
    yaml.safe_load("""
schema:
    metadata: {name: sensors, version: "1.0.0"}
    graph:
        vertex_config:
            vertices:
            -   name: Device
                properties: [{name: device_id, type: STRING}, id, firmware]
                identity: [device_id]
        edge_config: {edges: []}
ingestion_model:
    resources:
    -   name: devices
        pipeline:
        -   vertex: Device
""")
)


def check(title: str, declaration: str) -> list[list[str]]:
    """Preview one merge and return a row per refusal it would make."""
    op = MergeManifestsOp.model_validate(yaml.safe_load(declaration))
    findings = preview_merge(maintenance, sensors, op).findings
    rows = [[title, f"`{f.kind}`", f.message] for f in findings]
    return rows or [[title, "none", ""]]


rows = check(
    "no key declared",
    "vertex_equivalences: [{left: Asset, right: Device, into: Machine}]",
)
rows += check(
    "a funnel over the members' own keys",
    """
vertex_equivalences:
-   {left: Asset, right: Device, into: Machine, identity: [asset_id, device_id]}
""",
)
rows += check(
    "the same funnel, its digest stored elsewhere",
    """
vertex_equivalences:
-   left: Asset
    right: Device
    into: Machine
    identity: [asset_id, device_id]
    digest_property: machine_key
""",
)
table(
    "`preview_merge`, one row per finding",
    ["declarations", "`kind`", "`message`"],
    rows,
)
