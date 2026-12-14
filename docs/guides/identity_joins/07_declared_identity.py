"""Step 7: the classes key on different columns; the join declares the key."""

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
                properties: [asset_id, serial_number]
                identity: [asset_id]
            -   name: WorkOrder
                properties: [work_order_id]
                identity: [work_order_id]
        edge_config:
            edges:
            -   {source: WorkOrder, target: Asset, relation: targets}
ingestion_model:
    resources:
    -   name: assets
        pipeline:
        -   vertex: Asset
    # A work order names its asset by asset_id and does not create it.
    -   name: work_orders
        pipeline:
        -   vertex: WorkOrder
        -   vertex: Asset
            lookup_only: true
        -   {from: WorkOrder, to: Asset, relation: targets}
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
                properties: [device_id, serial]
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
    identity: [serial_number]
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
            {"asset_id": "A2", "serial_number": "SN-200"},
        ],
        "devices": [
            {"device_id": "D7", "serial": "SN-100"},
            {"device_id": "D9", "serial": "SN-300"},
        ],
        "work_orders": [
            {"work_order_id": "WO-7", "asset_id": "A1"},
        ],
    },
    classes=["Machine"],
)
