# Joining on a shared key

Two manifests, written for two systems, each declare a class for the same
machines. `merge_manifests` combines the manifests into one, and a vertex
equivalence says which of their classes are one. Steps 5 and 6 join classes that
already key on the same column.

## 5. How do two classes from two manifests become one?

Declare them equivalent, and name the joined class with `into`. Both key on
`serial_number`, so the joined class keeps that key, and each manifest's
resource, *assets* or *devices*, now writes *Machine*.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    A["<i>Asset</i> · <i>maintenance</i> manifest<hr><table><tr><th>serial_number</th><th>name&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td></tr></table>"]
    D["<i>Device</i> · <i>sensors</i> manifest<hr><table><tr><th>serial_number</th><th>firmware&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>4.2</td></tr><tr><td>SN-300</td><td>4.0</td></tr></table>"]
    M["<i>Machine</i> · key serial_number<hr><table><tr><th>serial_number</th><th>name</th><th>firmware&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td><td class='k'>4.2</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td><td>·</td></tr><tr><td>SN-300</td><td>·</td><td>4.0</td></tr></table>"]
    A -->|"Asset is Machine"| M
    D -->|"Device is Machine"| M
```

```yaml title="the join: op in merge_manifests(maintenance, sensors, op)"
--8<-- "docs/guides/identity_joins/05_two_classes.py:declare"
```

??? example "The whole script: `05_two_classes.py`"

    ```python
    --8 < --"docs/guides/identity_joins/05_two_classes.py"
    ```

It prints the class, then the vertex each record becomes:

--8<-- "docs/guides/identity_joins/05_two_classes.out"

Press 1 is in both: its row from each side carries `SN-100`.

[Merging manifests](../../concepts/schema/merging_manifests.md#declaring-which-types-are-one)
covers equivalences, and
[Combine two manifests (20)](../../examples/manifest-union/index.md) joins two
systems.

## 6. What if the key has another name on one side?

The sensor feed calls the serial number `serial`. A canonical map renames each
side's words before the join: the left map renames *Asset* to *Machine*, and
the right map renames a device's `serial` to `serial_number`. The left map names
the joined class, so the equivalence needs no `into`.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart LR
    A["<i>Asset</i> · <i>maintenance</i> manifest<hr><table><tr><th>serial_number</th><th>name&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td></tr></table>"]
    D["<i>Device</i> · <i>sensors</i> manifest<hr><table><tr><th>serial</th><th>firmware&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>4.2</td></tr><tr><td>SN-300</td><td>4.0</td></tr></table>"]
    M["<i>Machine</i> · key serial_number<hr><table><tr><th>serial_number</th><th>name</th><th>firmware&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>Press&nbsp;1</td><td class='k'>4.2</td></tr><tr><td>SN-200</td><td>Lathe&nbsp;2</td><td>·</td></tr><tr><td>SN-300</td><td>·</td><td>4.0</td></tr></table>"]
    A -->|"Asset is called Machine"| M
    D -->|"serial is called serial_number"| M
```

```yaml title="the join: op in merge_manifests(maintenance, sensors, op)"
--8<-- "docs/guides/identity_joins/06_canonical_maps.py:declare"
```

??? example "The whole script: `06_canonical_maps.py`"

    ```python
    --8 < --"docs/guides/identity_joins/06_canonical_maps.py"
    ```

It prints the class, then the vertex each record becomes:

--8<-- "docs/guides/identity_joins/06_canonical_maps.out"

The sensor records still carry `serial`. The joined class stores it as
`serial_number`, so device `SN-100` joins Press 1.

A map can also join several classes of one side, such as machines and
production lines into `Equipment`: see
[Merging manifests](../../concepts/schema/merging_manifests.md#naming-the-merged-type)
and [Combine manifests with a routed source (21)](../../examples/router-union-alignment/index.md).

## Next

[Joining on a new key](joining_on_a_new_key.md): classes that key their rows on
columns of their own.
