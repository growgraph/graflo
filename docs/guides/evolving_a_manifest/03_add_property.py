"""Step 3: add a property."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import apply_evolution, ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# Step 2, as written in changes.yaml (step 7).
renamed = apply_evolution(manifest, ops_from_yaml("changes.yaml")[:1])

# --8<-- [start:step]
from graflo.architecture.evolution import AddVertexPropertiesOp

added = apply_evolution(
    renamed,
    [
        AddVertexPropertiesOp(
            additions={"Machine": [{"name": "commissioned_on", "type": "DATETIME"}]}
        )
    ],
)
machine = added.graph_schema.core_schema.vertex_config["Machine"]
print([(p.name, p.type) for p in machine.properties])
# --8<-- [end:step]
