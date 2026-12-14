"""Step 9: record the change."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

ops = ops_from_yaml("changes.yaml")

# --8<-- [start:step]
from graflo.architecture.evolution import FileCommitStore, build_commit

commit = build_commit(manifest, ops, label="key machines by serial number")
print(FileCommitStore(".graflo/commits").append(commit))
# --8<-- [end:step]
