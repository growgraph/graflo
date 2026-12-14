"""Step 6: declare the relation both ways."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import apply_evolution, ops_from_yaml

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# Steps 2 to 5, as written in changes.yaml (step 7).
trimmed = apply_evolution(manifest, ops_from_yaml("changes.yaml")[:4])

# --8<-- [start:declare]
from graflo.architecture.evolution import DeclareEdgeInversesOp
from graflo.architecture.profile import audit_inverses

machines = apply_evolution(
    trimmed, [DeclareEdgeInversesOp(inverses={"targets": "has_work_order"})]
)
print("\n".join(audit_inverses(machines).to_lines()))
# --8<-- [end:declare]
