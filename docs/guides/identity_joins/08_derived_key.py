"""Step 8: each source spells the key its own way; each derives a common one."""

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
                properties: [{name: asset_id, type: STRING}, serial_number]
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
                properties: [{name: device_id, type: STRING}, serial]
                identity: [device_id]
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
-   left: Asset
    right: Device
    identity: [match_key]
    derive:
        match_key:
            assets: {input: [serial_number]}
            devices: {input: [serial]}
    fallback: own_key
# --8<-- [end:declare]
""")
)
plant = merge_manifests(maintenance, sensors, op)

describe(plant, "Machine")
show(
    plant,
    {
        "assets": [
            {"asset_id": "A1", "serial_number": "SN-100"},
            {"asset_id": "A2"},
        ],
        "devices": [
            {"device_id": "D7", "serial": "sn-100"},
            {"device_id": "D9", "serial": "SN-300"},
        ],
    },
)
