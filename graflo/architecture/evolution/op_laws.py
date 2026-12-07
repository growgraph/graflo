"""One record per evolution op: how it applies, what it writes and reads, how it is undone.

The records are registered by the op families in :mod:`.laws`, which this
module re-exports; laws are tested against them generically: every op in the
vocabulary has exactly one record, and every record is complete.
"""

from __future__ import annotations

from .laws import OpLaws, laws_for, op_kind, op_laws, op_models

__all__ = ["OpLaws", "laws_for", "op_kind", "op_laws", "op_models"]
