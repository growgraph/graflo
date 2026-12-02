"""Generate the refusal kinds page from the registry.

Writes ``concepts/schema/refusal_kinds.md`` into the virtual docs directory
that ``mkdocs-gen-files`` feeds into the build: every refusal kind and every
inverse-finding kind with its layer, how it is lifted and where an ``accept``
entry may name it, read from :mod:`graflo.architecture.refusal` and the
``ACCEPTABLE`` set of each model that takes ``accept``. The page cannot drift
from the code, so it must not be committed under ``docs/``.
"""

from __future__ import annotations

import mkdocs_gen_files

from graflo.architecture.evolution.ops import (
    CanonicalizeOp,
    CanonicalMap,
    MergeManifestsOp,
    MergeVerticesOp,
    VertexEquivalence,
)
from graflo.architecture.refusal import (
    INVERSE_FINDING_KINDS,
    REFUSAL_KINDS,
    Layer,
    RefusalRule,
    Remedy,
)

PAGE = "concepts/schema/refusal_kinds.md"

#: Where an ``accept`` entry is written, by model.
SITES: tuple[tuple[str, frozenset[str]], ...] = (
    ("an equivalence", VertexEquivalence.ACCEPTABLE),
    ("a canonical map", CanonicalMap.ACCEPTABLE),
    ("`canonicalize`", CanonicalizeOp.ACCEPTABLE),
    ("`merge_vertices`", MergeVerticesOp.ACCEPTABLE),
    ("`merge_manifests`", MergeManifestsOp.ACCEPTABLE),
)

LAYERS: dict[Layer, str] = {
    "op": "Op preconditions",
    "merge-names": "Merge: names and maps",
    "merge-identity": "Merge: identity",
    "schema-union": "Merge: schema union",
    "query": "Queries",
    "write": "Writes",
    "inverse": "Inverse findings",
}

REMEDIES: dict[Remedy, str] = {
    "fix": "only a change to the input lifts it",
    "declare": (
        "a settling declaration lifts it: an equivalence, its `into` or "
        "`identity`, a rename, `key_spaces` or `origins`"
    ),
    "acknowledge": "an `accept` entry accepting the consequence lifts it",
    "force": (
        "an `accept` entry naming its subjects overrides the disagreement, "
        "where the instance can be forced"
    ),
    "review": "a reviewer may silence the finding by its id",
    "policy": "a run policy, such as `name_conflict`, chooses the result",
}


def _lifted_by(kind: str, rule: RefusalRule) -> str:
    remedies = ", ".join(rule.remedies)
    sites = [name for name, acceptable in SITES if kind in acceptable]
    return f"{remedies} ({', '.join(sites)})" if sites else remedies


def _page() -> str:
    lines = [
        "# Refusal kinds",
        "",
        "Every refusal carries a stable kind (`check`), and every kind has a",
        "rule: the layer that raises it and how it is lifted. This page is",
        "generated from those rules.",
        "",
        "| Remedy | Meaning |",
        "|---|---|",
        *(f"| `{remedy}` | {meaning} |" for remedy, meaning in REMEDIES.items()),
        "",
        "A kind lifted by `acknowledge` or `force` is accepted with an `accept`",
        "entry at one of the places named beside it; see",
        "[Accepting a refusal](merging_manifests.md#accepting-a-refusal).",
        "",
    ]
    for layer, title in LAYERS.items():
        if layer == "inverse":
            continue
        rows = [
            (kind, rule) for kind, rule in REFUSAL_KINDS.items() if rule.layer == layer
        ]
        lines += [
            f"## {title}",
            "",
            "| Kind | Lifted by | Meaning |",
            "|---|---|---|",
            *(
                f"| `{kind}` | {_lifted_by(kind, rule)} | {rule.description} |"
                for kind, rule in rows
            ),
            "",
        ]
    lines += [
        "## Inverse findings",
        "",
        "Findings of `graflo inverses audit`, not refusals. A finding whose",
        "kind is `review` may be silenced by listing its id as reviewed; any",
        "other kind is reported on every run, and a reviewed list naming it is",
        "refused (`unsuppressible-finding`). See",
        "[Findings you have reviewed](manifest_evolution.md#findings-you-have-reviewed).",
        "",
        "| Kind | Remedy | Meaning |",
        "|---|---|---|",
        *(
            f"| `{kind}` | {', '.join(rule.remedies)} | {rule.description} |"
            for kind, rule in INVERSE_FINDING_KINDS.items()
        ),
        "",
    ]
    return "\n".join(lines)


with mkdocs_gen_files.open(PAGE, "w") as f:
    f.write(_page())
