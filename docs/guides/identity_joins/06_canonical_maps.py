"""Step 6: the same key under another name: a canonical map renames it."""

import yaml
from show_keys import describe, show

from graflo import GraphManifest
from graflo.architecture.evolution import MergeManifestsOp, merge_manifests

maintenance = GraphManifest.from_config(
    yaml.safe_load("""
schema:
    metadata: {name: maintenance, version: "1.0.0"}
    graph:
        vertex_config:
            vertices:
            -   name: Asset
                properties: [serial_number, name]
                identity: [serial_number]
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
                properties: [serial, firmware]
                identity: [serial]
        edge_config: {edges: []}
ingestion_model:
    resources:
    -   name: devices
        pipeline:
        -   vertex: Device
""")
)

op = MergeManifestsOp.model_validate(
    yaml.safe_load("""
# --8<-- [start:declare]
canonical_maps:
    left: {vertices: {Asset: Machine}}
    right: {properties: {Device: {serial: serial_number}}}
vertex_equivalences:
-   {left: Asset, right: Device}
# --8<-- [end:declare]
""")
)
plant = merge_manifests(maintenance, sensors, op)

describe(plant, "Machine")
show(
    plant,
    {
        "assets": [
            {"serial_number": "SN-100", "name": "Press 1"},
            {"serial_number": "SN-200", "name": "Lathe 2"},
        ],
        # The sensor feed's records keep their own column name.
        "devices": [
            {"serial": "SN-100", "firmware": "4.2"},
            {"serial": "SN-300", "firmware": "4.0"},
        ],
    },
)
