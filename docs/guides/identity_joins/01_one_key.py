"""Step 1: rows of one class with the same key are one vertex."""

import yaml
from show_keys import show

from graflo import GraphManifest

plant = GraphManifest.from_config(
    yaml.safe_load("""
schema:
    metadata: {name: plant, version: "1.0.0"}
    graph:
        vertex_config:
            vertices:
            # --8<-- [start:declare]
            -   name: Machine
                properties: [serial_number, name, line]
                identity: [serial_number]
            # --8<-- [end:declare]
        edge_config: {edges: []}
ingestion_model:
    resources:
    -   name: register
        pipeline:
        -   vertex: Machine
""")
)

show(
    plant,
    {
        "register": [
            {"serial_number": "SN-100", "name": "Press 1"},
            {"serial_number": "SN-200", "name": "Lathe 2"},
            {"serial_number": "SN-100", "line": "L1"},
        ]
    },
)
