"""Step 6: store the reverse edges."""

from suthing import FileHandle

from graflo import GraphManifest
from graflo.architecture.evolution import apply_evolution, ops_from_yaml
from graflo.architecture.profile import audit_inverses

manifest = GraphManifest.from_config(FileHandle.load("maintenance.yaml"))
manifest.finish_init()

# Steps 2 to 6, as written in changes.yaml (step 7).
machines = apply_evolution(manifest, ops_from_yaml("changes.yaml"))

# --8<-- [start:step]
from graflo.architecture.evolution import plan_realize_inverses

plan = plan_realize_inverses(machines, strategy="materialized")
print(plan.ops)
both_ways = apply_evolution(machines, plan.ops)
print("\n".join(audit_inverses(both_ways).to_lines()))
# --8<-- [end:step]
