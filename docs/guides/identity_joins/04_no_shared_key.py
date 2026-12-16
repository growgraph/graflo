"""Step 4: rows with no single key column: a hash, then a funnel."""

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
            # --8<-- [start:hash]
            -   name: Part
                properties:
                -   {name: vendor, type: STRING}
                -   {name: part_no, type: STRING}
                -   description
                hash_identity_properties: [vendor, part_no]
            # --8<-- [end:hash]
            # --8<-- [start:funnel]
            -   name: Machine
                properties:
                -   {name: serial_number, type: STRING}
                -   {name: mac, type: STRING}
                -   name
                identity_funnel:
                    branches:
                    -   {id: serial, properties: [serial_number]}
                    -   {id: network, properties: [mac]}
            # --8<-- [end:funnel]
        edge_config: {edges: []}
ingestion_model:
    resources:
    -   name: parts
        pipeline:
        -   vertex: Part
    -   name: network
        pipeline:
        -   vertex: Machine
""")
)

describe(plant, "Part")
describe(plant, "Machine")
show(
    plant,
    {
        "parts": [
            {"vendor": "Acme", "part_no": "B-12", "description": "belt"},
            {"vendor": "Acme", "part_no": "B-12", "description": "drive belt"},
            {"vendor": "Bolt & Co", "part_no": "B-12", "description": "bolt"},
        ],
        "network": [
            {"serial_number": "SN-100", "mac": "00:1a:3c", "name": "Press 1"},
            {"serial_number": "SN-100", "name": "Press 1"},
            {"mac": "00:1a:3c", "name": "Press 1"},
        ],
    },
)
