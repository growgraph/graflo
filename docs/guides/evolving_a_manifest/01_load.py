"""Step 1: load the manifest."""

# --8<-- [start:step]
from suthing import FileHandle

from graflo import GraphManifest

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()
print(manifest.graph_schema.metadata.version)
# --8<-- [end:step]
