# Joining classes by identity

Two systems describe the same machines. The maintenance system's manifest,
*maintenance*, declares a class *Asset*; the sensor feed's, *sensors*, a class
*Device*. Joining
the two classes gives one class, *Machine*, in which an asset and a device that
describe the same machine are one vertex.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    A["<i>Asset</i> · <i>maintenance</i> manifest<hr><table><tr><th>asset_id</th><th>serial_number&nbsp;&nbsp;</th></tr><tr><td class='k'>A1</td><td class='k'>SN-100</td></tr><tr><td>A2</td><td>·</td></tr></table>"]
    D["<i>Device</i> · <i>sensors</i> manifest<hr><table><tr><th>device_id</th><th>serial&nbsp;&nbsp;</th></tr><tr><td class='k'>D7</td><td class='k'>sn-100</td></tr><tr><td>D9</td><td>SN-300</td></tr></table>"]
    A <-->|"the same machine?"| D
```

Which rows are one machine is decided by a key: two rows are one vertex when
their keys are equal. Here the classes do not agree on which column is the key,
and they spell the serial number differently. This guide gets there in nine
steps, each with a harder key than the last:

| Page | Steps | Question |
|---|---|---|
| [The key of a class](key_of_a_class.md) | 1 to 4 | Which rows of one class are one vertex? |
| [Joining on a shared key](joining_on_a_shared_key.md) | 5 and 6 | How do two classes become one when both carry the same key? |
| [Joining on a new key](joining_on_a_new_key.md) | 7 to 9 | And when each keys its rows on a column of its own? |

## How to read the pages

Names of classes, resources and manifests are in italics (*Machine*,
*register*, *maintenance*); properties, and values quoted in the text, are in code
(`serial_number`, `SN-100`).

Each box in a diagram is a table: a source's records or a class's vertices, its
name above the line. An arrow points from what is written to where it lands.

| Mark | Means |
|---|---|
| orange row | one of the rows that become one vertex, or the vertex they become |
| red cell | a value the step warns about |
| `·` | a value no row supplied |

## Running the steps

Install GraFlo (`pip install graflo`) and take the scripts from
[`docs/guides/identity_joins/`](https://github.com/growgraph/graflo/tree/main/docs/guides/identity_joins).
Each step is one script, run from that directory, for example
`python 05_two_classes.py`. It declares the manifests, joins them, and prints
Markdown tables: the joined class's properties, then the vertex each record
becomes, one row per record. Rows with the same key are one vertex. Nothing is
written to a database: `show_keys.py` casts each record through its resource
and prints the result.

??? example "`show_keys.py`"

    ```python
    --8 < --"docs/guides/identity_joins/show_keys.py"
    ```

## What to read next

- [Vertex identity](../../concepts/schema/vertex_identity.md): every way to key
  a class, and every lookup option.
- [Merging manifests](../../concepts/schema/merging_manifests.md): the full
  rules of a join.
- [Finding a key for your data](../identity_inference.md): propose a key from a
  sample of your records.
- [Find matching columns across systems (18)](../../examples/cross-resource-identity/index.md):
  find which columns of two sources hold the same identifier.
