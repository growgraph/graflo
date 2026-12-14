"""Step 7: write the change set down."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import (
    AddVertexPropertiesOp,
    DeclareEdgeInversesOp,
    RemoveVertexPropertiesOp,
    RenameVerticesOp,
    ReplaceIdentityOp,
    apply_evolution,
)

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# Steps 2 to 6, one op at a time.
machines = manifest
for op in [
    RenameVerticesOp(renames={"Asset": "Machine"}),
    AddVertexPropertiesOp(
        additions={"Machine": [{"name": "commissioned_on", "type": "DATETIME"}]}
    ),
    ReplaceIdentityOp(
        replacements={
            "Machine": {
                "to": {"mode": "natural", "identity": ["serial_number"]},
                "retire": "demote",
                "retire_as": "by_asset_id",
                "endpoints": "pin_to_retired",
            }
        }
    ),
    RemoveVertexPropertiesOp(removals={"Machine": ["location_code"]}),
    DeclareEdgeInversesOp(inverses={"targets": "has_work_order"}),
]:
    machines = apply_evolution(machines, [op])

# --8<-- [start:step]
from graflo.architecture.evolution import manifest_hash, ops_from_yaml

ops = ops_from_yaml("changes.yaml")
changed = apply_evolution(manifest, ops)
print(manifest_hash(changed) == manifest_hash(machines))
changed.to_yaml("machines.yaml")
# --8<-- [end:step]
