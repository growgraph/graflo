"""Step 5: remove a property."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import apply_evolution, ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# Steps 2 to 4, as written in changes.yaml (step 7).
rekeyed = apply_evolution(manifest, ops_from_yaml("changes.yaml")[:3])

# --8<-- [start:step]
from graflo.architecture.evolution import RemoveVertexPropertiesOp

trimmed = apply_evolution(
    rekeyed, [RemoveVertexPropertiesOp(removals={"Machine": ["location_code"]})]
)
print(
    [
        p.name
        for p in trimmed.graph_schema.core_schema.vertex_config["Machine"].properties
    ]
)
# --8<-- [end:step]
