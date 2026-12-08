"""Execution surface for actor extraction and assembly orchestration."""

from __future__ import annotations

from collections import defaultdict

from graflo.architecture.graph_types import (
    AssemblyContext,
    ExtractionContext,
    GraphAssemblyResult,
    GraphEntity,
)

from .actor import ActorWrapper


class ActorExecutor:
    """Owns runtime extraction and assembly orchestration for an ActorWrapper."""

    def __init__(self, root: ActorWrapper):
        self.root = root

    def extract(self, doc: dict) -> ExtractionContext:
        extraction_ctx = ExtractionContext()
        return self.root(extraction_ctx, doc=doc)

    def assemble(
        self, extraction_ctx: ExtractionContext
    ) -> defaultdict[GraphEntity, list]:
        """The assembled entities; :meth:`assemble_result` adds the attached documents."""
        return self.assemble_result(extraction_ctx).entities

    def assemble_result(self, extraction_ctx: ExtractionContext) -> GraphAssemblyResult:
        assembly_ctx = AssemblyContext.from_extraction(extraction_ctx)
        entities = self.root.assemble(assembly_ctx)
        return GraphAssemblyResult(
            entities=entities, attached=dict(assembly_ctx.acc_attached)
        )
