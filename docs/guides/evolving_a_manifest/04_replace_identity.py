"""Step 4: key machines by serial number."""

from show import show_pipeline
from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import apply_evolution, ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# Steps 2 and 3, as written in changes.yaml (step 7).
added = apply_evolution(manifest, ops_from_yaml("changes.yaml")[:2])

# --8<-- [start:step]
from graflo.architecture.evolution import ReplaceIdentityOp

rekeyed = apply_evolution(
    added,
    [
        ReplaceIdentityOp(
            replacements={
                "Machine": {
                    "to": {"mode": "natural", "identity": ["serial_number"]},
                    "retire": "demote",
                    "retire_as": "by_asset_id",
                    "endpoints": "pin_to_retired",
                }
            }
        )
    ],
)
machine = rekeyed.graph_schema.core_schema.vertex_config["Machine"]
print(machine.identity, [(s.name, s.properties) for s in machine.secondary_identities])
show_pipeline(rekeyed, "work_orders")
# --8<-- [end:step]
