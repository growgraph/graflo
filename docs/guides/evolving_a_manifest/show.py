"""Print one resource's pipeline as YAML."""

import yaml

from graflo import GraphManifest


def show_pipeline(manifest: GraphManifest, resource: str) -> None:
    """Print the pipeline of the resource named ``resource``."""
    found = next(r for r in manifest.ingestion_model.resources if r.name == resource)
    print(
        yaml.safe_dump(found.to_minimal_canonical_dict()["pipeline"], sort_keys=False)
    )
