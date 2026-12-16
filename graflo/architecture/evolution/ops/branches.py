"""Identity branch declarations for a merged vertex."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from typing import Any

from pydantic import Field as PydanticField
from pydantic import ValidationInfo, field_validator, model_validator

from graflo.architecture.base import ConfigBaseModel, lifts_renamed
from graflo.architecture.contract.ingestion.functions import (
    BUILTIN_MODULE,
    read_function,
    resolve_function,
)
from graflo.architecture.contract.ingestion.steps.models import TransformGuardConfig
from graflo.architecture.schema.identity_funnel import IdentityBranch, IdentityFunnel


class DerivationSpec(ConfigBaseModel):
    """How one resource derives a key from its raw doc fields."""

    input: list[str] = PydanticField(
        ...,
        min_length=1,
        description=(
            "RAW source-doc field names fed to the function, in order. "
            "Documents keep their original keys after property renames, so "
            "canonical property names are usually wrong here."
        ),
    )
    function: str = PydanticField(
        default="normalized_key",
        description=(
            "The function, a built-in (GSTL §11) or ``python:<module>.<name>``; "
            "called as ``function(*values, **params)``. The default trims and "
            "casefolds one value."
        ),
    )
    params: dict[str, Any] = PydanticField(
        default_factory=dict,
        description="Keyword parameters for the function.",
    )
    when: TransformGuardConfig | None = PydanticField(
        default=None,
        description=(
            "Run the step only for documents whose RAW field holds one of the "
            "listed values (``{field, in}``). A merge derives this guard from "
            "how the resource produces the class; one set here replaces it. "
            "Not allowed on a spec keyed by member: the member decides."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _read_function(cls, data: Any, info: ValidationInfo) -> Any:
        if not isinstance(data, Mapping):
            return data
        return read_function(
            data,
            lift=lifts_renamed(info),
            default_module=BUILTIN_MODULE,
            default_name="normalized_key",
        )

    @field_validator("function")
    @classmethod
    def _resolves(cls, value: str) -> str:
        resolve_function(value)
        return value


def _refuse_member_keyed_guards(
    kind: str, sources: Mapping[str, Any], label: str
) -> None:
    """A spec keyed by member may not carry ``when``: the member decides."""
    for resource, entry in sources.items():
        if not isinstance(entry, dict):
            continue
        if not entry:
            raise ValueError(
                f"{kind} {label!r}: resource {resource!r} keys its sources by "
                "member but names none"
            )
        guarded = sorted(m for m, spec in entry.items() if spec.when is not None)
        if guarded:
            raise ValueError(
                f"{kind} {label!r}: member-keyed sources for resource "
                f"{resource!r} set `when` on {guarded}; the member already "
                "decides, and the guard is derived from how the resource "
                "produces it"
            )


class DerivedKey(ConfigBaseModel):
    """A key each source derives from its own columns: one ``derive`` entry.

    ``name`` is the canonical key an identity branch keys on by name:
    the digest's input, not where the digest is stored (that is
    :attr:`VertexEquivalence.digest_property`). ``sources`` is
    keyed by resource, because derivation inputs are that resource's raw
    column names. An entry is either

    * one :class:`DerivationSpec` — the resource derives the key the
      same way for every record of the class it produces; or
    * a dict keyed by member class — the resource produces several members
      and which one a record *is* decides the derivation. A member is keyed by
      its own name on its side or by its canonical one.

    The merge reads how the resource produces the class on its side and guards
    each step with ``when``: a member-keyed spec on the discriminator values
    that route onto its member, a single spec behind a ``vertex_router`` on
    the values that route onto the class, and nothing for a plain ``vertex``
    step. An explicit :attr:`DerivationSpec.when` replaces the derived guard.
    """

    name: str = PydanticField(
        ...,
        description=(
            "The derived key; identity branches key on it by name. Not "
            "where the key is stored: see `VertexEquivalence.digest_property`."
        ),
    )
    sources: dict[str, DerivationSpec | dict[str, DerivationSpec]] = PydanticField(
        ...,
        min_length=1,
        description=(
            "Per-resource derivation: ``{resource: spec}``, or ``{resource: "
            "{member_class: spec}}`` when the member a document is must decide "
            "the derivation."
        ),
    )

    @model_validator(mode="after")
    def _validate_sources(self) -> DerivedKey:
        _refuse_member_keyed_guards("derived branch", self.sources, self.name)
        return self

    def specs_for(self, resource: str) -> list[DerivationSpec]:
        """Derivations *resource* contributes to this branch, in order."""
        spec = self.sources.get(resource)
        if spec is None:
            return []
        return [spec] if isinstance(spec, DerivationSpec) else list(spec.values())

    def members_for(self, resource: str) -> list[str] | None:
        """Member classes keying *resource*'s specs, or ``None`` if unkeyed."""
        spec = self.sources.get(resource)
        return list(spec) if isinstance(spec, dict) else None


#: A funnel branch over canonical properties the members already carry: one
#: name, or a composite ``[a, b]`` whose fields must all be present.
RawBranch = str | list[str]


#: One entry of :attr:`VertexEquivalence.identity`: a name or a composite,
#: over properties the members carry or over derived keys.
IdentityBranchDecl = RawBranch


def branch_fields(branch: IdentityBranchDecl) -> list[str]:
    """The canonical fields *branch* keys on."""
    return [branch] if isinstance(branch, str) else list(branch)


def branch_id(branch: IdentityBranchDecl) -> str:
    """The funnel branch id *branch* lowers to — part of the digest payload."""
    return "_".join(branch_fields(branch))


def identity_branches_funnel(branches: Sequence[IdentityBranchDecl]) -> IdentityFunnel:
    """The funnel *branches* declare, in declared order."""
    return IdentityFunnel(
        branches=[
            IdentityBranch(id=branch_id(branch), properties=branch_fields(branch))
            for branch in branches
        ]
    )


def check_identity_branches(
    branches: Sequence[IdentityBranchDecl],
    *,
    label: str,
    derived: Collection[str] = (),
) -> None:
    """Refuse a branch list no funnel can be built from, naming *label*.

    Non-empty; no empty composite; unique branch ids, since they take part
    in the digest.

    *derived* names the properties a ``derive`` block computes. A name or
    composite branch may key on them, but a composite is all derived or all
    properties, and every derived key is keyed on.
    """
    if not branches:
        raise ValueError(
            f"{label}: identity lists no branch; omit it to carry the members' "
            "shared key through"
        )
    for branch in branches:
        if isinstance(branch, list) and not branch:
            raise ValueError(f"{label}: an identity branch is empty")
    ids = [branch_id(branch) for branch in branches]
    repeated = sorted({i for i in ids if ids.count(i) > 1})
    if repeated:
        raise ValueError(f"{label}: identity repeats the branches {repeated}")
    raw_fields = {f for b in branches for f in branch_fields(b)}
    derived_names = set(derived)
    for branch in branches:
        if not isinstance(branch, list):
            continue
        properties = [f for f in branch if f not in derived_names]
        if properties and len(properties) < len(branch):
            raise ValueError(
                f"{label}: branch {branch} mixes derived keys with the "
                f"properties {properties}; derive {properties} too, e.g. with "
                "`normalized_key`, so every part of the branch is derived"
            )
    unused = sorted(derived_names - raw_fields)
    if unused:
        raise ValueError(
            f"{label}: derive computes {unused}, but no identity branch keys "
            "on them; list them in a branch or drop them"
        )
