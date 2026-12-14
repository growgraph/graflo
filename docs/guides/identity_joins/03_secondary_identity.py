"""Step 3: a source that names a machine only by another identifier."""

import yaml
from show_keys import describe, show

from graflo import GraphManifest

plant = GraphManifest.from_config(
    yaml.safe_load("""
schema:
    metadata: {name: plant, version: "1.0.0"}
    graph:
        vertex_config:
            vertices:
            # --8<-- [start:lookup]
            -   name: Machine
                properties: [serial_number, asset_tag, name]
                identity: [serial_number]
                secondary_identities:
                -   {name: by_tag, properties: [asset_tag]}
            # --8<-- [end:lookup]
            -   name: WorkOrder
                properties: [work_order_id, task]
                identity: [work_order_id]
        edge_config:
            edges:
            -   {source: WorkOrder, target: Machine, relation: targets}
ingestion_model:
    resources:
    -   name: register
        pipeline:
        -   vertex: Machine
    # A work order finds its machine by asset tag and never creates one.
    # --8<-- [start:find]
    -   name: work_orders
        pipeline:
        -   vertex: Machine
            lookup_only: true
        -   vertex: WorkOrder
        -   from: WorkOrder
            to: Machine
            relation: targets
            target_match: by_tag
    # --8<-- [end:find]
""")
)

describe(plant, "Machine")
show(
    plant,
    {
        "register": [
            {"serial_number": "SN-100", "asset_tag": "A-1", "name": "Press 1"},
            {"serial_number": "SN-200", "asset_tag": "A-2", "name": "Lathe 2"},
        ],
        "work_orders": [
            {"work_order_id": "WO-7", "task": "replace belt", "asset_tag": "A-2"},
            {"work_order_id": "WO-8", "task": "inspect", "asset_tag": "A-9"},
        ],
    },
    classes=["Machine"],
)
