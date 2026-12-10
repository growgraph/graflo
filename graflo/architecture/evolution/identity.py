"""Identity helpers the op laws and the differ share: the synthetic id field and edge selectors."""

from __future__ import annotations

import logging

from graflo.architecture.schema.vertex import (
    SecondaryIdentity,
)
from graflo.onto import SECONDARY_IDENTITY_SUGAR

logger = logging.getLogger(__name__)


#: Synthetic identity property of every non-natural identity mode, unless a funnel
#: target names its own ``digest_property``.
SYNTHETIC_ID_FIELD = "id"


def _matches_selector(
    entry: SecondaryIdentity, selector: str | list[str], declared: int
) -> bool:
    """Whether *selector* on an edge step resolves to *entry*.

    Mirrors :meth:`Vertex.secondary_identity`: by name, by field-set in any order, or
    via the bare ``secondary`` shorthand when the vertex declares exactly one.
    """
    if isinstance(selector, list):
        return frozenset(selector) == entry.field_set
    if selector == SECONDARY_IDENTITY_SUGAR:
        return declared == 1
    return selector == entry.name
