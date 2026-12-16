# The key of a class

Joining two classes rests on what a key does inside one: it decides which rows
are one vertex. Steps 1 to 4 show that for one class of one manifest, and each
ends with where the join uses it.

## 1. When are two rows one vertex?

When they carry the same value for the class's key, its `identity`. The first
row creates the vertex, and a later row with the same key adds what it carries.
A column the later row leaves empty keeps its value.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    R["<i>register</i> · records<hr><table><tr><th>serial_number</th><th>name</th><th>line&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td><td class='k'>·</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td><td>·</td></tr><tr><td class='k'>SN-100</td><td class='k'>·</td><td class='k'>L1</td></tr></table>"]
    M["<i>Machine</i> · key serial_number<hr><table><tr><th>serial_number</th><th>name</th><th>line&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td><td class='k'>L1</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td><td>·</td></tr></table>"]
    R --> M
```

```yaml title="schema: a class"
--8<-- "docs/guides/identity_joins/01_one_key.py:declare"
```

??? example "The whole script: `01_one_key.py`"

    ```python
    --8<-- "docs/guides/identity_joins/01_one_key.py"
    ```

It prints the vertex each record becomes:

--8<-- "docs/guides/identity_joins/01_one_key.out"

Three rows, two machines: rows 1 and 3 both carry `SN-100`.

**For the join:** two classes become one by the same rule. Rows from both sides
whose keys are equal are one vertex ([step 5](joining_on_a_shared_key.md#5-how-do-two-classes-from-two-manifests-become-one)).

[Vertex identity](../../concepts/schema/vertex_identity.md#a-natural-key)
covers natural keys.

## 2. How do two sources write one class?

Give both resources, *register* and *sensors*, a vertex step for the class. Each writes on the same key, so
a machine that both sources describe is one vertex, holding what each knows.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    R["<i>register</i> · records<hr><table><tr><th>serial_number</th><th>name&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td></tr></table>"]
    S["<i>sensors</i> · records<hr><table><tr><th>serial_number</th><th>firmware&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>4.2</td></tr><tr><td>SN-300</td><td>4.0</td></tr></table>"]
    M["<i>Machine</i> · key serial_number<hr><table><tr><th>serial_number</th><th>name</th><th>firmware&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td><td class='k'>4.2</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td><td>·</td></tr><tr><td>SN-300</td><td>·</td><td>4.0</td></tr></table>"]
    R --> M
    S --> M
```

```yaml title="ingestion_model: two resources"
--8<-- "docs/guides/identity_joins/02_two_resources.py:declare"
```

??? example "The whole script: `02_two_resources.py`"

    ```python
    --8<-- "docs/guides/identity_joins/02_two_resources.py"
    ```

It prints the vertex each record becomes:

--8<-- "docs/guides/identity_joins/02_two_resources.out"

**For the join:** step 5 does the same across two manifests, where each source
starts in a class of its own.

## 3. What if a source knows a machine only by another identifier?

A work-order export names machines by asset tag, not by serial number. Declare
the tag as a lookup, a secondary identity: it never decides which rows are one
vertex, but it finds a vertex that exists. The *work_orders* resource marks
*Machine* as `lookup_only`, so it never creates a machine, and its edge finds
its target `by_tag`.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    W["<i>work_orders</i> · records<hr><table><tr><th>work_order_id</th><th>task</th><th>asset_tag&nbsp;&nbsp;</th></tr><tr><td>WO-7</td><td>replace&nbsp;belt</td><td class='k'>A-2</td></tr><tr><td>WO-8</td><td>inspect</td><td class='x'>A-9</td></tr></table>"]
    M["<i>Machine</i> · key serial_number, lookup asset_tag<hr><table><tr><th>serial_number</th><th>asset_tag</th><th>name&nbsp;&nbsp;</th></tr><tr><td>SN-100</td><td>A-1</td><td>Press&nbsp;1</td></tr><tr><td>SN-200</td><td class='k'>A-2</td><td>Lathe&nbsp;2</td></tr></table>"]
    W -->|"targets, found by asset_tag"| M
```

```yaml title="schema: a class, with a lookup"
--8<-- "docs/guides/identity_joins/03_secondary_identity.py:lookup"
```

```yaml title="ingestion_model: a resource"
--8<-- "docs/guides/identity_joins/03_secondary_identity.py:find"
```

??? example "The whole script: `03_secondary_identity.py`"

    ```python
    --8<-- "docs/guides/identity_joins/03_secondary_identity.py"
    ```

It prints the class, the vertex each record becomes, and the machine each
work order looks up:

--8<-- "docs/guides/identity_joins/03_secondary_identity.out"

`WO-7` names `A-2` and is linked to Lathe 2. `WO-8` names `A-9`, which no
machine carries, so it gets no edge. The lookup reads the database, so machines
must be written before the work orders that look them up: resources run in the
order they are declared.

**For the join:** when two classes are joined on a new key, each one's old key
stays as a lookup like this one, so a source that knows only the old key still
finds its machine ([step 7](joining_on_a_new_key.md#7-what-if-the-two-classes-key-on-different-columns)).

[Vertex identity](../../concepts/schema/vertex_identity.md#a-source-that-knows-only-another-identifier)
covers lookups, and
[Link by an alternative identifier (16)](../../examples/secondary-identities/index.md)
runs a source that describes only relations.

## 4. What if no single column is a key?

Neither the vendor nor the part number identifies a part alone.
`hash_identity_properties` keys the class on a digest of both, stored in `id`.
Each property a digest reads declares its `type`: the digest hashes the
typed value, so `"7"` from a CSV and `7` from JSON give one key.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    R["<i>parts</i> · records<hr><table><tr><th>vendor</th><th>part_no</th><th>description&nbsp;&nbsp;</th></tr><tr><td class='k'>Acme</td><td class='k'>B-12</td><td class='k'>belt</td></tr><tr><td class='k'>Acme</td><td class='k'>B-12</td><td class='k'>drive&nbsp;belt</td></tr><tr><td>Bolt&nbsp;&amp;&nbsp;Co</td><td>B-12</td><td>bolt</td></tr></table>"]
    P["<i>Part</i> · key id, a digest of vendor and part_no<hr><table><tr><th>id</th><th>vendor</th><th>part_no</th><th>description&nbsp;&nbsp;</th></tr><tr><td class='k'>f48a5ca3</td><td class='k'>Acme</td><td class='k'>B-12</td><td class='k'>drive&nbsp;belt</td></tr><tr><td>8541238e</td><td>Bolt&nbsp;&amp;&nbsp;Co</td><td>B-12</td><td>bolt</td></tr></table>"]
    R --> P
```

```yaml title="schema: a class"
--8<-- "docs/guides/identity_joins/04_no_shared_key.py:hash"
```

Rows 1 and 2 are one part, which keeps the description written last.

Machines are harder: one source knows a serial number, another only a MAC
address. A funnel keys each row on a digest of the first branch it fills:

```mermaid
flowchart LR
    r[a row] --> s{"serial_number<br/>filled?"}
    s -->|yes| ks["id = digest of serial_number"]
    s -->|no| m{"mac<br/>filled?"}
    m -->|yes| km["id = digest of mac"]
    m -->|no| none[no key: not written]
```

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    R["<i>network</i> · records<hr><table><tr><th>serial_number</th><th>mac</th><th>name&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>00:1a:3c</td><td class='k'>Press&nbsp;1</td></tr><tr><td class='k'>SN-100</td><td class='k'>·</td><td class='k'>Press&nbsp;1</td></tr><tr><td class='x'>·</td><td class='x'>00:1a:3c</td><td class='x'>Press&nbsp;1</td></tr></table>"]
    M["<i>Machine</i> · key id, a funnel<hr><table><tr><th>id</th><th>serial_number</th><th>mac</th><th>name&nbsp;&nbsp;</th></tr><tr><td class='k'>c12dc98e</td><td class='k'>SN-100</td><td class='k'>00:1a:3c</td><td class='k'>Press&nbsp;1</td></tr><tr><td class='x'>a7a2bc95</td><td class='x'>·</td><td class='x'>00:1a:3c</td><td class='x'>Press&nbsp;1</td></tr></table>"]
    R --> M
```

```yaml title="schema: a class"
--8<-- "docs/guides/identity_joins/04_no_shared_key.py:funnel"
```

??? example "The whole script: `04_no_shared_key.py`"

    ```python
    --8<-- "docs/guides/identity_joins/04_no_shared_key.py"
    ```

It prints the class, then the vertex each record becomes:

--8<-- "docs/guides/identity_joins/04_no_shared_key.out"

Rows 1 and 2 fill the serial number, so they are one machine. Row 3 has only the
MAC address and takes the second branch, so it becomes a second vertex, though
it describes the same press. Rows join only when they fill the same branch.

**For the join:** a joined class can be keyed on a funnel over each source's
own columns ([step 8](joining_on_a_new_key.md#8-what-if-each-side-spells-the-key-its-own-way-or-lacks-it)).
A digest key is computed, never read from a row, which matters when a source
fills the column the digest is stored in ([step 9](joining_on_a_new_key.md#9-how-do-i-see-what-a-join-would-refuse-before-running-it)).

[Vertex identity](../../concepts/schema/vertex_identity.md#records-without-a-key)
covers digest keys, and
[One vertex per thing across sources (17)](../../examples/identity-funnel/index.md)
runs a funnel over three sources.

## Next

[Joining on a shared key](joining_on_a_shared_key.md): two classes from two
manifests.
