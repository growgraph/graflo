"""(De)serialization for contract operations.

The op models are already pydantic under an ``op``-discriminated union, but the
union was only ever used as a type annotation: there was no way to load a
*heterogeneous* list of ops from YAML, so change sets could not be stored,
transported or replayed. This module closes that gap.

``RevisionOp`` is ``ManifestOp`` minus
:class:`~graflo.architecture.evolution.ops.MergeManifestsOp`, derived from the
union so a new op is a revision op without a second list. Merge is binary
(two manifests in, one out) and is rejected by the unary dispatcher anyway. A
revision applies to exactly one manifest, so merge is not a revision op.
"""

from __future__ import annotations

import typing
from typing import TYPE_CHECKING, Annotated, Any, Union

from pydantic import AfterValidator, BeforeValidator, TypeAdapter
from pydantic import Field as PydanticField
from suthing import FileHandle, yaml_dumper, yaml_loader

from .canonicalize import canonical_op_payload
from .ops import (
    ManifestOp,
    MergeManifestsOp,
    read_op_kind,
    refuse_beyond_i_json,
)

#: Every op that can appear in a revision: the full vocabulary except the
#: binary ``merge_manifests``, derived from ``ManifestOp``.
_REVISION_MODELS: tuple[type, ...] = tuple(
    model
    for model in typing.get_args(typing.get_args(ManifestOp)[0])
    if model is not MergeManifestsOp
)

if TYPE_CHECKING:
    RevisionOp = ManifestOp
else:
    RevisionOp = Annotated[
        Union[_REVISION_MODELS],  # noqa: UP007 - a union built from a tuple
        PydanticField(discriminator="op"),
        BeforeValidator(read_op_kind),
        AfterValidator(refuse_beyond_i_json),
    ]

_op_adapter: TypeAdapter[Any] = TypeAdapter(RevisionOp)
_op_list_adapter: TypeAdapter[list[Any]] = TypeAdapter(list[RevisionOp])


def op_from_dict(payload: dict[str, Any]) -> Any:
    """Validate one op payload into its concrete model, keyed by ``op``."""
    return _op_adapter.validate_python(payload)


def ops_from_dicts(
    payloads: list[dict[str, Any]], context: dict[str, Any] | None = None
) -> list[Any]:
    """Validate a heterogeneous list of op payloads under validation *context*."""
    return _op_list_adapter.validate_python(payloads, context=context)


def op_to_dict(op: Any) -> dict[str, Any]:
    """The payload of one op: its canonical form (spec §8.1).

    Loads back as the same op by construction: only constant defaults are left
    out, and discriminators such as ``op`` and ``IdentityTarget.mode`` are kept.
    """
    return canonical_op_payload(op)


def ops_to_dicts(ops: list[Any]) -> list[dict[str, Any]]:
    """Serialize ops to plain dicts that load back identically."""
    return [op_to_dict(op) for op in ops]


def ops_from_yaml(source: str | Any) -> list[Any]:
    """Load ops from a YAML file path, or from a YAML string.

    Accepts either a bare list of op mappings or a mapping with an ``ops`` key.
    """
    if isinstance(source, str) and ("\n" in source or source.lstrip().startswith("-")):
        import yaml

        payload = yaml.load(source, Loader=yaml_loader)
    else:
        payload = FileHandle.load(source)
    if isinstance(payload, dict):
        payload = payload.get("ops", [])
    if not isinstance(payload, list):
        raise ValueError(
            "expected a list of operations, or a mapping with an 'ops' key; "
            f"got {type(payload).__name__}"
        )
    return ops_from_dicts(payload)


def ops_to_yaml_str(ops: list[Any]) -> str:
    """Serialize ops to a YAML list."""
    import yaml

    return yaml.dump(
        ops_to_dicts(ops), Dumper=yaml_dumper, sort_keys=False, default_flow_style=False
    )


def is_revision_op(op: ManifestOp) -> bool:
    """Whether *op* may appear in a revision (i.e. is not binary)."""
    return not isinstance(op, MergeManifestsOp)


__all__ = [
    "RevisionOp",
    "is_revision_op",
    "op_from_dict",
    "op_to_dict",
    "ops_from_dicts",
    "ops_from_yaml",
    "ops_to_dicts",
    "ops_to_yaml_str",
]
