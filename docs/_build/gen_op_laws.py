"""Generate the op laws page from the op registry.

Writes ``concepts/schema/op_laws.md`` into the virtual docs directory that
``mkdocs-gen-files`` feeds into the build: one row per evolution op, read from
:mod:`graflo.architecture.evolution.laws`, with whether it can be undone, the
kinds of slot its footprints can name, how a merge splits it, and whether it
reaches the ingestion block. The page cannot drift from the code, so it must
not be committed under ``docs/``.
"""

from __future__ import annotations

import types
from collections.abc import Callable
from typing import Any

import mkdocs_gen_files

from graflo.architecture.evolution import footprint
from graflo.architecture.evolution.laws import OpLaws, op_laws

PAGE = "concepts/schema/op_laws.md"

#: The slot constructors of :mod:`graflo.architecture.evolution.footprint`, and
#: the kind of slot each names.
SLOT_KINDS: dict[Any, str] = {
    footprint.vertex_slot: "vertex",
    footprint.property_slot: "vertex property",
    footprint.relation_slot: "relation",
    footprint.edge_slot: "edge",
    footprint.edge_property_slot: "edge properties",
    footprint.resource_slot: "resource",
    footprint.resource_name_slot: "resource name",
    footprint._relation_members: "relation edge set",
}

#: Slot constants, by name, and the kind of slot each is.
SLOT_CONSTANTS: dict[str, str] = {
    "PROFILE": "database profile",
    "WHOLE_MANIFEST": "whole manifest",
    "INGESTION": "ingestion",
    "RESOURCE_ORDER": "resource order",
}

#: Slots written as literals, by their first element.
SLOT_LITERALS: dict[str, str] = {"bindings": "bindings"}

#: The order kinds are listed in.
ORDER = [
    "whole manifest",
    "vertex",
    "vertex property",
    "relation",
    "relation edge set",
    "edge",
    "edge properties",
    "database profile",
    "ingestion",
    "resource",
    "resource name",
    "resource order",
    "bindings",
]


#: What a footprint's cascade adds: the resources and bindings it rewrites.
CASCADE = ("resource", "resource name", "bindings")


def _parts(fn: Any) -> list[types.FunctionType]:
    """*fn* with what a decorator wraps or closes over."""
    parts = [fn]
    wrapped = getattr(fn, "__wrapped__", None)
    if isinstance(wrapped, types.FunctionType):
        parts.append(wrapped)
    parts += [
        cell.cell_contents
        for cell in fn.__closure__ or ()
        if isinstance(cell.cell_contents, types.FunctionType)
    ]
    return parts


def _codes(fn: types.FunctionType) -> list[types.CodeType]:
    """*fn*'s code and every code object nested in it."""
    out, codes = [], [fn.__code__]
    while codes:
        code = codes.pop()
        out.append(code)
        codes += [c for c in code.co_consts if isinstance(c, types.CodeType)]
    return out


def slot_kinds(fn: Callable[..., Any], seen: set[int] | None = None) -> set[str]:
    """The kinds of slot *fn* can name.

    Read from the slot constructors its code calls, and from the helpers it
    calls that return slots themselves (``*_reads``, ``*_writes``); the
    cascade adds the resources and bindings it rewrites. Other helpers return
    names or compare slots, and are not followed.
    """
    seen = set() if seen is None else seen
    kinds: set[str] = set()
    for part in _parts(fn):
        if id(part) in seen:
            continue
        seen.add(id(part))
        codes = _codes(part)
        for const in (c for code in codes for c in code.co_consts):
            if isinstance(const, tuple) and const and const[0] in SLOT_LITERALS:
                kinds.add(SLOT_LITERALS[const[0]])
        for name in (n for code in codes for n in code.co_names):
            value = part.__globals__.get(name)
            if name in SLOT_CONSTANTS:
                kinds.add(SLOT_CONSTANTS[name])
            elif value in SLOT_KINDS:
                kinds.add(SLOT_KINDS[value])
            elif name == "_cascade":
                kinds.update(CASCADE)
            elif isinstance(value, types.FunctionType) and name.endswith(
                ("_reads", "_writes")
            ):
                kinds |= slot_kinds(value, seen)
    return kinds


def _undone(laws: OpLaws) -> str:
    if laws.irreversible is not None:
        return f"no: {laws.irreversible}"
    if laws.irreversible_when is not None:
        return "yes, unless this instance cannot be (see its reason)"
    return "yes"


def _split(laws: OpLaws) -> str:
    if laws.split is None:
        return "never"
    return ", ".join(f"`{name}` by {how}" for name, how in laws.split)


def _kinds(fn: Callable[..., Any], empty: str) -> str:
    kinds = slot_kinds(fn)
    return ", ".join(kind for kind in ORDER if kind in kinds) or empty


def _page() -> str:
    by_family: dict[str, list[OpLaws]] = {}
    for laws in op_laws().values():
        family = laws.apply.__module__.rsplit(".", 1)[-1]
        by_family.setdefault(family, []).append(laws)
    lines = [
        "# Op laws",
        "",
        "Every evolution op registers its laws once: how it applies, what it",
        "writes and reads, how it is undone and how a three-way merge splits it.",
        "Applying, footprints, inversion and the merge all read that record, so",
        "this page, generated from it, says what they do.",
        "",
        "- **Undone**: whether `invert_op` can build the op that undoes it, or",
        "  why not.",
        "- **Writes** and **Reads**: the kinds of slot its footprints can name,",
        "  found from the slot constructors their code calls. A slot is a",
        "  location in a manifest; two ops whose writes meet conflict, and a read",
        "  is disturbed by a write at or above it",
        "  ([Slots](versioning.md#slots)).",
        "- **Split**: how a three-way merge divides the op into one op per slot.",
        "- **Ingestion**: whether its effect reaches past the schema into the",
        "  ingestion block, so a caller holding only a schema can refuse it.",
        "",
    ]
    for family in sorted(by_family):
        lines += [
            f"## {family.replace('_', ' ').capitalize()}",
            "",
            "| Op | Undone | Writes | Reads | Split | Ingestion |",
            "|---|---|---|---|---|---|",
        ]
        for laws in sorted(by_family[family], key=lambda r: r.kind):
            writes = _kinds(laws.writes, "what its payload names")
            reads = _kinds(laws.reads, "nothing beyond its writes")
            lines.append(
                f"| `{laws.kind}` | {_undone(laws)} | {writes} | "
                f"{reads} | {_split(laws)} | "
                f"{'yes' if laws.rewrites_ingestion else 'no'} |"
            )
        lines.append("")
    return "\n".join(lines)


with mkdocs_gen_files.open(PAGE, "w") as f:
    f.write(_page())
