"""Linking partial records to entities, over the key contract.

A producer that holds only some properties of the entities it describes -- an
extractor, a form, a partial feed -- states them as records
(``PartialRecord``) of a ``RecordGraph``. This package links those records to
entities:

- ``records`` -- the record, graph and resolution models;
- ``resolve`` -- ``resolve_records`` identifies a batch by keys alone, stages
  what it cannot identify with the reason, and ``write_record_graphs`` writes
  what resolved;
- ``candidates`` -- ``gather_candidates`` lists the entities a staged record
  may be, graded against what it states, and ``support`` says whether a
  candidate's features identify it.
- ``statements`` -- ``resolve`` turns statements (affirmed or denied, done,
  planned or hedged, with their stated and said times) into the facts that hold
  at a time, with history, conflicts and withdrawals; ``slot_rules`` reads which
  slots are single-valued, exclusive or stateful from a schema;
- ``assertions`` -- ``statement_container`` writes statements as the provenance
  aspect's ``Assertion`` vertices, one triple each, ``read_statements`` reads
  them back, about one entity or all, and ``graph_time`` is the newest time a
  record was written;
- ``reconcile`` -- ``reconcile`` keeps a graph's stated relations to what their
  statements resolve to: it deletes what does not hold and writes what does.
  ``reconcile_derived`` keeps the derived types of a maintained manifest,
  entities and properties included;
- ``facts`` -- ``derive_facts``: the derived elements that statements and rows
  give together;
- ``labels`` -- ``Labels``: who may see a fact, from who may see its sources;
- ``restamp`` -- ``restamp_derived`` keeps reserved values (access zones) on what
  records reach in line with lineage when a record is about to be written
  with another stamp.

Every keyed decision is ``graflo.hq.identify.identify``; what this package
adds is batch state: records found by other records of the batch, staging,
minting, ownership and the write.

It is not exported from any ``graflo`` façade; import its modules directly
(``graflo.link.records``, ``graflo.link.resolve``, ``graflo.link.candidates``,
``graflo.link.statements``, ``graflo.link.assertions``, ``graflo.link.reconcile``,
``graflo.link.facts``, ``graflo.link.labels``, ``graflo.link.restamp``).
"""

__all__ = [
    "assertions",
    "candidates",
    "facts",
    "labels",
    "reconcile",
    "records",
    "resolve",
    "restamp",
    "statements",
]
