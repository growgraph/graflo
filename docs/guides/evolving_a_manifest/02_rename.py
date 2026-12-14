"""Step 2: rename a type."""

from show import show_pipeline
from suthing import FileHandle

from graflo import GraphManifest

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# --8<-- [start:step]
from graflo.architecture.evolution import RenameVerticesOp, apply_evolution

renamed = apply_evolution(manifest, [RenameVerticesOp(renames={"Asset": "Machine"})])
print(renamed.graph_schema.metadata.version)
show_pipeline(renamed, "work_orders")
# --8<-- [end:step]
