# Joining on a new key

The maintenance system keys assets on `asset_id`, the sensor feed keys devices
on `device_id`. Neither key can key the joined class, since a device has no
asset id, so the join declares the key. Steps 7 to 9 declare it, derive it when
the sides spell it differently, and check a join before running it.

## 7. What if the two classes key on different columns?

Declare the key on the equivalence with `identity`. Both sides carry the serial
number, the device under its canonical name, so it can key *Machine*. Each
side's own key stays on the class as a lookup, named after the manifest it came
from: `maintenance__asset_id` and `sensors__device_id`.

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart TB
    A["<i>Asset</i> · key asset_id<hr><table><tr><th>asset_id</th><th>serial_number&nbsp;&nbsp;</th></tr><tr><td class='k'>A1</td><td class='k'>SN-100</td></tr><tr><td>A2</td><td>SN-200</td></tr></table>"]
    D["<i>Device</i> · key device_id<hr><table><tr><th>device_id</th><th>serial&nbsp;&nbsp;</th></tr><tr><td class='k'>D7</td><td class='k'>SN-100</td></tr><tr><td>D9</td><td>SN-300</td></tr></table>"]
    M["<i>Machine</i> · key serial_number<hr><table><tr><th>serial_number</th><th>maintenance__asset_id</th><th>sensors__device_id&nbsp;&nbsp;</th></tr><tr><td class='k'>SN-100</td><td class='k'>A1</td><td class='k'>D7</td></tr><tr><td>SN-200</td><td>A2</td><td>·</td></tr><tr><td>SN-300</td><td>·</td><td>D9</td></tr></table>"]
    A -->|"keyed on serial_number"| M
    D -->|"keyed on serial_number"| M
```

```mermaid
erDiagram
    Asset {
        text asset_id PK
        text serial_number
    }
    Device {
        text device_id PK
        text serial
    }
    Machine {
        text serial_number PK
        text maintenance__asset_id UK "lookup maintenance"
        text sensors__device_id UK "lookup sensors"
    }
    Asset ||--|| Machine : "is"
    Device ||--|| Machine : "is"
```

```yaml title="the join: op in merge_manifests(maintenance, sensors, op)"
--8<-- "docs/guides/identity_joins/07_declared_identity.py:declare"
```

??? example "The whole script: `07_declared_identity.py`"

    ```python
    --8 < --"docs/guides/identity_joins/07_declared_identity.py"
    ```

It prints the class, the vertex each record becomes, and the machine each
work order looks up:

--8<-- "docs/guides/identity_joins/07_declared_identity.out"

The work order names its asset by `asset_id`, `A1`. The lookup `maintenance`
still finds machine `SN-100` by it, though the class is now keyed on the serial
number.

[Merging manifests](../../concepts/schema/merging_manifests.md#keying-the-merged-type)
covers declared keys.

## 8. What if each side spells the key its own way, or lacks it?

The sensor feed writes `sn-100`, the maintenance system `SN-100`, and asset `A2`
has no serial number. A derived branch computes a key, `match_key`, for each
resource (*assets*, *devices*) from its own column; `normalized_key`, the default, trims and
lowercases it. `fallback: own_key` keys a row that derives no key on its own
key, so it is still written.

```mermaid
flowchart LR
    r[a row] --> s{"match_key<br/>derived?"}
    s -->|yes| k1["id = digest of match_key"]
    s -->|no| o["id = digest of the row's own key:<br/>maintenance__asset_id or sensors__device_id"]
```

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart TB
    A["<i>Asset</i> · key asset_id<hr><table><tr><th>asset_id</th><th>serial_number&nbsp;&nbsp;</th></tr><tr><td class='k'>A1</td><td class='k'>SN-100</td></tr><tr><td>A2</td><td>·</td></tr></table>"]
    D["<i>Device</i> · key device_id<hr><table><tr><th>device_id</th><th>serial&nbsp;&nbsp;</th></tr><tr><td class='k'>D7</td><td class='k'>sn-100</td></tr><tr><td>D9</td><td>SN-300</td></tr></table>"]
    M["<i>Machine</i> · key id, a funnel<hr><table><tr><th>id</th><th>match_key</th><th>maintenance__asset_id</th><th>sensors__device_id</th><th>serial_number&nbsp;&nbsp;</th></tr><tr><td class='k'>fa852126</td><td class='k'>sn-100</td><td class='k'>A1</td><td class='k'>D7</td><td class='k'>sn-100</td></tr><tr><td>dc3af44f</td><td>·</td><td>A2</td><td>·</td><td>·</td></tr><tr><td>29a136e3</td><td>sn-300</td><td>·</td><td>D9</td><td>SN-300</td></tr></table>"]
    A -->|"match_key from serial_number"| M
    D -->|"match_key from serial"| M
```

```yaml title="the join: op in merge_manifests(maintenance, sensors, op)"
--8<-- "docs/guides/identity_joins/08_derived_key.py:declare"
```

??? example "The whole script: `08_derived_key.py`"

    ```python
    --8 < --"docs/guides/identity_joins/08_derived_key.py"
    ```

It prints the class, then the vertex each record becomes:

--8<-- "docs/guides/identity_joins/08_derived_key.out"

Both spellings derive `sn-100`, so device `D7` and asset `A1` are one machine.
`A2` is keyed on its asset id. `serial_number` holds the value written last.

[Merging manifests](../../concepts/schema/merging_manifests.md#deriving-the-key-per-source)
lists the derivations, and
[Combine two manifests (20)](../../examples/manifest-union/index.md) runs this
join on three files.

## 9. How do I see what a join would refuse, before running it?

`preview_merge` takes the same arguments as `merge_manifests` and returns every
finding instead of stopping at the first. Here the sensor feed has a real `id`
column, and a funnel over the two own keys would store its digest in `id`:

```mermaid
--8<-- "docs/guides/identity_joins/table_style.mmd"
flowchart TB
    A["<i>Asset</i> · key asset_id<hr><table><tr><th>asset_id</th><th>serial_number&nbsp;&nbsp;</th></tr><tr><td>A1</td><td>SN-100</td></tr></table>"]
    D["<i>Device</i> · key device_id<hr><table><tr><th>device_id</th><th>id&nbsp;&nbsp;</th></tr><tr><td>D7</td><td class='x'>inv-0042</td></tr></table>"]
    M["<i>Machine</i> · key id, a funnel over asset_id and device_id<hr><table><tr><th>id</th><th>maintenance__asset_id</th><th>sensors__device_id&nbsp;&nbsp;</th></tr><tr><td>digest&nbsp;of&nbsp;A1</td><td>A1</td><td>·</td></tr><tr><td class='x'>digest&nbsp;of&nbsp;D7</td><td>·</td><td>D7</td></tr></table>"]
    A --> M
    D -->|"inv-0042 would be replaced"| M
```

```mermaid
flowchart LR
    op[the join's declarations] --> p[preview_merge]
    p -->|findings| fix[change the declarations]
    fix --> p
    p -->|no findings| m[merge_manifests]
```

???+ example "The whole script: `09_check_first.py`"

    ```python
    --8 < --"docs/guides/identity_joins/09_check_first.py"
    ```

It prints what each declaration would be refused for:

--8<-- "docs/guides/identity_joins/09_check_first.out"

With no key declared, the two sides disagree. The funnel would replace each
device's `id` with its digest, so it is refused. Storing the digest in another
column, `machine_key`, with `digest_property` leaves nothing to refuse. A side
whose own key is a digest is different: that digest is computed, never read
from a row, so the joined digest may take its column.

[Merging manifests](../../concepts/schema/merging_manifests.md#previewing-every-conflict)
covers the preview, and
[Refusal kinds](../../concepts/schema/refusal_kinds.md) lists every finding.

## Next

Back to the [overview](index.md), or on to
[Merging manifests](../../concepts/schema/merging_manifests.md) for the full
rules.
