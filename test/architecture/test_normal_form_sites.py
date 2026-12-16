"""Every rewrite a contract model performs on load is registered under a rule.

A validator, ``normalize()``, init hook or extra input name that changes a
document changes its canonical form and every hash it reaches.
``normal_form.SITES`` and ``normal_form.ALIASES`` register each under the GSTL
specification's Appendix F rule it implements, or as refusing, internal or
delegating. A failure here names a site or an alias to register: state its rule
(a new rewrite also goes into Appendix F), or say that it does not rewrite.
"""

from __future__ import annotations

from graflo.architecture.evolution.normal_form import (
    ALIASES,
    DELEGATES,
    INTERNAL,
    REFUSES,
    RULES,
    SITES,
    UNDESCRIBED,
    contract_aliases,
    contract_sites,
)
from graflo.architecture.evolution.spec_tables import contract_models

MODELS = contract_models()
FOUND = contract_sites(MODELS)
FOUND_ALIASES = contract_aliases(MODELS)
KNOWN = RULES | set(UNDESCRIBED)


def test_every_site_is_registered() -> None:
    missing = sorted(set(FOUND) - set(SITES))
    assert missing == [], f"register these sites in normal_form.SITES: {missing}"


def test_no_registered_site_is_stale() -> None:
    assert sorted(set(SITES) - set(FOUND)) == []


def test_every_alias_is_registered() -> None:
    assert sorted(FOUND_ALIASES - set(ALIASES)) == []
    assert sorted(set(ALIASES) - FOUND_ALIASES) == []


def test_owner_names_are_unambiguous() -> None:
    owners: dict[str, set[str]] = {}
    for (name, _), owner in FOUND.items():
        owners.setdefault(name, set()).add(owner.__module__)
    assert {name: mods for name, mods in owners.items() if len(mods) > 1} == {}


def test_every_entry_names_known_rules() -> None:
    for site, entry in SITES.items():
        if isinstance(entry, str):
            assert entry in (REFUSES, INTERNAL, DELEGATES), site
        else:
            assert entry and set(entry) <= KNOWN, site
    assert set(ALIASES.values()) <= KNOWN | {REFUSES}


def test_every_undescribed_rule_is_applied() -> None:
    applied = {
        rule for entry in SITES.values() if not isinstance(entry, str) for rule in entry
    } | set(ALIASES.values())
    assert sorted(set(UNDESCRIBED) - applied) == []
    assert all(rule.startswith("U") for rule in UNDESCRIBED)


def test_every_appendix_f_rule_is_applied() -> None:
    applied = {
        rule for entry in SITES.values() if not isinstance(entry, str) for rule in entry
    } | set(ALIASES.values())
    assert sorted(RULES - applied) == []
