"""Step 2: two sources write one class; their rows meet on its key."""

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
            -   name: Machine
                properties: [serial_number, name, firmware]
                identity: [serial_number]
        edge_config: {edges: []}
ingestion_model:
    resources:
    # --8<-- [start:declare]
    -   name: register
        pipeline:
        -   vertex: Machine
    -   name: sensors
        pipeline:
        -   vertex: Machine
    # --8<-- [end:declare]
""")
)

show(
    plant,
    {
        "register": [
            {"serial_number": "SN-100", "name": "Press 1"},
            {"serial_number": "SN-200", "name": "Lathe 2"},
        ],
        "sensors": [
            {"serial_number": "SN-100", "firmware": "4.2"},
            {"serial_number": "SN-300", "firmware": "4.0"},
        ],
    },
)
