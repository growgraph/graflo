"""Hypothesis example budgets, scaled by the loaded profile.

Two profiles: ``full`` runs every property test at the count it is written
with; ``ci`` (the default) runs a fifth of it, derandomized. Select one with
``HYPOTHESIS_PROFILE=full`` or ``--hypothesis-profile=full``.

A test that sets its own ``max_examples`` overrides the profile, so it states
its count at the full budget through :func:`examples` instead.
"""

from __future__ import annotations

from hypothesis import settings

#: ``max_examples`` of the ``full`` profile: Hypothesis's own default, so a test
#: with no count of its own keeps it.
FULL = 100


def register_profiles() -> None:
    settings.register_profile("full", max_examples=FULL, deadline=None)
    settings.register_profile(
        "ci",
        max_examples=FULL // 5,
        deadline=None,
        derandomize=True,
        database=None,
    )


def disable_local_constants() -> None:
    """Stop Hypothesis biasing draws with constants from the modules loaded so far.

    Hypothesis seeds some draws with literals it scrapes from every local module
    already imported. graflo imports lazily, so that pool depends on which tests
    ran earlier in the process, and a derandomized law can pass or fail with the
    test order. There is no setting for it; the pool's accessor is replaced with
    one that returns an empty pool, and a Hypothesis that no longer has the
    accessor fails here rather than turning the pool back on unnoticed.
    """
    from hypothesis.internal.conjecture import providers
    from hypothesis.internal.floats import float_to_int
    from sortedcontainers import SortedSet

    if not callable(getattr(providers, "_get_local_constants", None)):
        raise RuntimeError(
            "hypothesis.internal.conjecture.providers._get_local_constants is gone; "
            "find this Hypothesis version's way to disable the local constants pool"
        )
    empty = providers.Constants(
        integers=SortedSet(),
        floats=SortedSet(key=float_to_int),
        bytes=SortedSet(),
        strings=SortedSet(),
    )
    # A replacement of the private accessor, typed as that exact function.
    providers._get_local_constants = lambda: empty  # ty: ignore[invalid-assignment]


def examples(at_full: int, *, floor: int = 10, reduced: int | None = None) -> int:
    """*at_full* scaled by the loaded profile's share of the full budget.

    Args:
        at_full: The count under the ``full`` profile.
        floor: The least count under a reduced profile.
        reduced: The count under a reduced profile, in place of the scaled one;
            for a test parametrized so widely that a fifth of its count per
            parameter is still the heaviest part of the suite.
    """
    share = settings().max_examples / FULL
    if share < 1 and reduced is not None:
        return reduced
    return max(floor, round(at_full * share))
