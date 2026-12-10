"""Physical-profile checks the op laws share: native property types and bare edge specs."""

from __future__ import annotations

import logging

from graflo.architecture.contract.manifest import GraphManifest
from graflo.architecture.graph_types import EdgePhysicalKey
from graflo.architecture.refusal import OpRefusal
from graflo.architecture.schema.database_features import EdgePhysicalSpec
from graflo.architecture.schema.vertex import Property

from .refusal_subjects import prop_subject

logger = logging.getLogger(__name__)


def _assert_supported(manifest: GraphManifest, field: Property, owner: str) -> None:
    """Reject a target type the profile's backend cannot store natively.

    *owner* is the refusal subject of the vertex or edge that holds *field*.
    """
    from graflo.db.property_type_support import (
        UnsupportedPropertyTypeError,
        assert_property_type_supported,
    )

    schema = manifest.graph_schema
    if schema is None:
        return
    try:
        assert_property_type_supported(schema.db_profile.db_flavor, field)
    except UnsupportedPropertyTypeError as exc:
        raise OpRefusal(
            str(exc),
            check="not-applicable",
            subjects=(prop_subject(owner, field.name),),
        ) from exc


def bare_edge_spec(key: EdgePhysicalKey) -> EdgePhysicalSpec:
    """The spec the edge index ops create for *key*: nothing but its indexes."""
    source, target, relation, purpose = key
    return EdgePhysicalSpec(
        source=source, target=target, relation=relation, purpose=purpose
    )


def is_bare_edge_spec(spec: EdgePhysicalSpec) -> bool:
    """Whether *spec* carries nothing beyond its key: no index, no override."""
    return spec == bare_edge_spec(spec.physical_key)
