"""Step 8: undo the change."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

ops = ops_from_yaml("changes.yaml")

# --8<-- [start:step]
from graflo.architecture.evolution import invert_ops

inverses, blockers = invert_ops(ops, manifest=manifest)
print(blockers)
# --8<-- [end:step]
