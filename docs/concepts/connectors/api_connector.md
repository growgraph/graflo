# API connector

An API [connector](../glossary.md#connector) reads JSON records from a REST endpoint, for example the work orders that a plant's maintenance system serves over HTTP. Use it when the records you want in the graph sit behind an API rather than in files or a database. This page shows how to declare an endpoint, where its address and credentials go, and how to read a result that the API returns in pages.

## A first example

Suppose the maintenance system answers `GET /api/work-orders?offset=0&limit=100` with:

```json
{
  "data": [
    {"id": "WO-1001", "machine_serial": "SN-4471", "status": "open"},
    {"id": "WO-1002", "machine_serial": "SN-2210", "status": "closed"}
  ],
  "has_more": true
}
```

Add this `bindings` block to a [manifest](../glossary.md#manifest) that has a `work_orders` [resource](../glossary.md#resource):

```yaml
bindings:
    connectors:
    -   name: work_orders_api
        path: /api/work-orders
        resource_name: work_orders
        pagination:
            request:
                strategy: offset
                page_size: 100
            response:
                records_path: data
                has_more_path: has_more
    connector_connection:
    -   connector: work_orders_api
        conn_proxy: maintenance_api
```

- `path` is appended to the base URL of the API.
- `resource_name` sends every record to the `work_orders` resource.
- `pagination` asks for 100 records per request (`offset=0&limit=100`, then `offset=100&limit=100`, and so on), takes the records from `data`, and stops when `has_more` is false.
- `conn_proxy: maintenance_api` is a [connection proxy](../glossary.md#connection-proxy): a label that stands for the base URL and the credentials, so the manifest holds neither.

Set the base URL and the token for that label:

```bash
export MAINTENANCE_API_BASE_URL=https://maintenance.example.com
export MAINTENANCE_API_TOKEN=your-token
```

Then load the manifest, register the connection from the environment, and run the ingestion:

```python
from pathlib import Path

from suthing import FileHandle

from graflo import GraphEngine, GraphManifest
from graflo.connections import GraphTablesConfig, InMemoryConnectionProvider

manifest = GraphManifest.from_config(FileHandle.load("manifest.yaml"))
manifest.finish_init()
bindings = manifest.require_bindings()

# Reads MAINTENANCE_API_BASE_URL and MAINTENANCE_API_TOKEN
provider = InMemoryConnectionProvider.from_env(bindings)

target = GraphTablesConfig(root=Path("artifacts/work-orders"))
engine = GraphEngine(target_db_flavor=target.connection_type)
engine.define_and_ingest(
    manifest=manifest,
    target_db_config=target,
    connection_provider=provider,
    recreate_schema=True,
)
```

Each request goes to `https://maintenance.example.com/api/work-orders` with the header `Authorization: Bearer your-token`. This run writes the graph to [graph tables](../glossary.md#graph-tables), Parquet files on disk, so you can try it without a database. To write to a database, pass its config, such as a `Neo4jConfig`, as `target_db_config`.

## Base URL and credentials

At run time a [connection provider](../glossary.md#connection-provider) maps each `conn_proxy` label to a `RestApiConnConfig`: a `base_url`, an optional `auth` (an `ApiAuth`), and optional `default_headers`. You fill the provider from environment variables or in Python.

### From environment variables

`InMemoryConnectionProvider.from_env(bindings)` finds every label the bindings use and reads the variables for each; for a label of API connectors it builds a `RestApiConnConfig`. The variable prefix is the label in upper case, with `-` replaced by `_`, followed by `_`: the label `maintenance_api` reads `MAINTENANCE_API_*`, and `sensor-feed` reads `SENSOR_FEED_*`. Labels of table, SPARQL and Kafka connectors in the same bindings are loaded by the same call.

| Variable | Required | Meaning |
|---|---|---|
| `{PREFIX}BASE_URL` | yes | Base URL. The connector's `path` is appended to it, so the base URL may carry a path of its own, such as `https://maintenance.example.com/v2`. |
| `{PREFIX}AUTH_TYPE` | no, default `bearer` | `bearer`, `api_key`, `basic` or `digest` |
| `{PREFIX}TOKEN` | for `bearer` and `api_key` | The token or key |
| `{PREFIX}USERNAME`, `{PREFIX}PASSWORD` | for `basic` and `digest` | User name and password |
| `{PREFIX}HEADER_NAME` | no, default `Authorization` | Header that carries the token or key |
| `{PREFIX}PREFIX` | no, default `Bearer` | Word written before the token (`bearer` only) |

A missing `{PREFIX}BASE_URL`, or an `AUTH_TYPE` other than these four, raises a `ValueError` that names the variable; every label with a problem is listed in that one error. With none of `TOKEN`, `USERNAME` and `PASSWORD` set, the API is taken to need no authentication and the requests carry no credential header.

When your variables do not follow the label, map the label to the prefix you use:

```python
provider = InMemoryConnectionProvider.from_env(
    bindings,
    env_prefix_map={"maintenance_api": "PLANT_MAINTENANCE_"},
)
```

To load a single label, call `RestApiConnConfig.from_env("MAINTENANCE_API_")` and register the result as below.

### In Python

Register a `RestApiConnConfig` yourself when the values come from somewhere else, such as a secret store, or when the API needs no authentication:

```python
from graflo.connections import ApiAuth, InMemoryConnectionProvider, RestApiConnConfig

provider = InMemoryConnectionProvider(
    {
        "maintenance_api": RestApiConnConfig(
            base_url="https://maintenance.example.com",
            auth=ApiAuth(
                auth_type="api_key", token="your-key", header_name="X-Api-Key"
            ),
            default_headers={"Accept": "application/json"},
        )
    }
)
```

The provider maps labels to configs only; which connector uses which label is read from the `connector_connection` rows when the run starts. Leave out `auth` for an API without authentication.

### Authentication types

| `auth_type` | Fields | What each request carries |
|---|---|---|
| `bearer` (default) | `token`, `header_name`, `prefix` | The header `{header_name}: {prefix} {token}`, by default `Authorization: Bearer <token>` |
| `api_key` | `token`, `header_name` | The header `{header_name}: {token}`. Set `header_name`, for example to `X-Api-Key`; the default is `Authorization`. |
| `basic` | `username`, `password` | HTTP Basic authentication |
| `digest` | `username`, `password` | HTTP Digest authentication |

## Pagination

Most APIs return a large result in pages. `pagination` has two parts: `request` says how to ask for a page, and `response` says where the records and the paging signals sit in the JSON body. For each page, GraFlo:

1. Sends a request to the base URL plus `path`, with the connector's `params`, any [session tokens](#session-tokens-carry_params), and the paging parameters of the strategy.
2. Reads the records at `response.records_path`.
3. Decides from the response whether another page exists; see [When paging stops](#when-paging-stops).
4. Works out the next offset, page number or cursor.

### Strategies

| `strategy` | Query parameters sent | How the next page is found |
|---|---|---|
| `offset` (default) | `offset_param` = current offset, `limit_param` = `page_size` | The value at `next_offset_path` when the response has one; otherwise the offset grows by `page_size` |
| `page` | `page_param` = page number, `per_page_param` = `page_size` | The page number grows by one |
| `cursor` | `cursor_param` = the token, left out of the first request unless `initial_cursor` is set | The token at `cursor_path` |

An API that names its offset parameters `skip` and `take`:

```yaml
pagination:
    request:
        strategy: offset
        offset_param: skip
        limit_param: take
        page_size: 50
    response:
        records_path: data
        has_more_path: has_more
```

The requests carry `skip=0&take=50`, then `skip=50&take=50`, and so on. Set `limit_param: null` for an API that rejects a page-size parameter.

An API with numbered pages that answers `{"results": {"items": [...], "has_next_page": true}}`:

```yaml
pagination:
    request:
        strategy: page
        per_page_param: page_size
        page_size: 25
    response:
        records_path: results.items
        has_more_path: results.has_next_page
```

An API that returns a token for the next page, as in `{"items": [...], "pagination": {"next_cursor": "eyJpZCI6MTF9"}}`:

```yaml
pagination:
    request:
        strategy: cursor
        cursor_param: cursor
    response:
        records_path: items
        cursor_path: pagination.next_cursor
```

The cursor strategy sends no page-size parameter. If the API expects one, put it in the connector's `params`.

### Request fields

| Field | Default | Strategy | Meaning |
|---|---|---|---|
| `strategy` | `offset` | all | `offset`, `page` or `cursor` |
| `page_size` | `100` | offset, page | Records asked for per request |
| `offset_param` | `offset` | offset | Name of the offset parameter |
| `limit_param` | `limit` | offset | Name of the page-size parameter; `null` sends none |
| `initial_offset` | `0` | offset | Offset of the first request |
| `page_param` | `page` | page | Name of the page-number parameter |
| `per_page_param` | `per_page` | page | Name of the page-size parameter |
| `initial_page` | `1` | page | Number of the first page |
| `cursor_param` | `cursor` | cursor | Name of the cursor parameter |
| `initial_cursor` | `null` | cursor | Cursor sent with the first request |
| `carry_params` | `{}` | all | Session tokens to send back; see [Session tokens](#session-tokens-carry_params) |

### Response fields

All paths are [dot paths](#dot-paths-and-response-shapes) into the JSON body.

| Field | Default | Meaning |
|---|---|---|
| `records_path` | `null` | Where the list of records is, such as `data` or `results.items` |
| `has_more_path` | `null` | A true or false flag that says whether another page exists |
| `next_offset_path` | `null` | The offset to request next |
| `total_count_path` | `null` | Total number of records across all pages; used together with `offset_path` |
| `offset_path` | `null` | The offset of this page, as the API echoes it |
| `cursor_path` | `null` | The token for the next page |
| `ok_path` | `null` | A success flag every body carries, such as `ok`; a body where it is not `true` is an [error](#errors), even with status 200 |
| `error_path` | `null` | An error code in the body, such as `error`; named in the error, and a non-empty value is an error on its own |
| `batch_metadata_paths` | `{}` | Values of the response to copy into every record of the page, as `{record field: path}`, for example `{_batch_id: result_id}` |
| `auto_detect` | `false` | Fill the unset paths from the first response; see [Detecting paths](#detecting-paths-from-the-first-response) |

### When paging stops

After each page, GraFlo looks for the first configured signal in this order and decides by that signal alone:

| Order | Configured | Paging stops when |
|---|---|---|
| 1 | `has_more_path` | The value is false or missing |
| 2 | `next_offset_path` | The value is missing or `null` |
| 3 | `total_count_path` and `offset_path`, both present in the response | offset + records on this page reaches the total |
| 4 | `cursor_path`, with the cursor strategy | The value is missing or empty |
| 5 | none of the above | A page has no records |

Reading also stops when `IngestionParams.max_items` records have been read, and, with the cursor strategy, when a response holds no next cursor. An endpoint that ignores the paging parameters returns the same records on every page, so rule 5 never stops it: give such an endpoint one of the first four signals, or read it in one request as described next.

### One request

Without `pagination`, GraFlo sends a single request and expects the body to be a JSON array; each element becomes a record. An object body raises a `ValueError`, because only `pagination.response` can say where the records are. For an endpoint that returns everything in one object, such as `{"data": [...]}`, use the cursor strategy without a `cursor_path`: GraFlo reads the first page, finds no next cursor, and stops.

```yaml
pagination:
    request:
        strategy: cursor
    response:
        records_path: data
```

### Page size and batch size

`page_size` is what each request asks the API for. It comes from the connector because it is the value the endpoint is known to accept: many APIs cap their page size and reject a larger one. `IngestionParams.batch_size` replaces `page_size` only when you set `batch_size` yourself; the default batch size never does. Separately, a page with more records than `batch_size` is split into several batches for [casting](../glossary.md#casting).

`IngestionParams.max_items` caps the number of records read from the connector, across all pages. The last request asks only for the remaining records. Both `batch_size` and `max_items` are fields of `IngestionParams`, which you pass to `define_and_ingest` as `ingestion_params`.

## Dot paths and response shapes

A dot path is a list of segments joined by `.`. On an object, a segment is a key; on a list, it is a number that picks an element. `meta.next_cursor` reads `body["meta"]["next_cursor"]`, and `0.results` reads `body[0]["results"]`. A path that does not resolve yields no value.

| Shape of the body | Example | Configuration |
|---|---|---|
| An object that wraps the records | `{"results": [...], "count": 120}` | `records_path: results` |
| An array of records | `[{"id": "WO-1001"}, {"id": "WO-1002"}]` | No `pagination`, or `pagination` without `records_path` |
| An array that wraps one object | `[{"results": [...], "count": 120}]` | Start every path with `0.`, such as `records_path: 0.results` |

For the array that wraps one object:

```json
[
  {
    "results": [{"id": "WO-1001"}, {"id": "WO-1002"}],
    "count": 120,
    "offset": 0,
    "next_offset": 100
  }
]
```

```yaml
pagination:
    request:
        strategy: offset
        page_size: 100
    response:
        records_path: 0.results
        total_count_path: 0.count
        offset_path: 0.offset
        next_offset_path: 0.next_offset
```

The paging signals read these paths as they would on an object body.

### Detecting paths from the first response

With `auto_detect: true`, GraFlo reads the first response and fills each response path you left unset with the first of these top-level keys that the body has. It logs the paths it found at INFO level. Paths you set are kept.

| Path | Keys tried, in order |
|---|---|
| `records_path` | `results`, `data`, `items`, `records`, `entries`, `rows`; otherwise the only key that holds a list of objects |
| `has_more_path` | `has_more`, `hasMore` |
| `next_offset_path` | `next_offset`, `nextOffset` |
| `total_count_path` | `count`, `total`, `total_count` |
| `offset_path` | `offset`, `skip` |
| `cursor_path` | `next_cursor`, `cursor`, `next_page_token` |

Detection looks only at the top level of an object body, so it misses nested keys such as `pagination.next_cursor`. On an array that wraps one object it finds nothing, and each element of the array becomes one record: set the `0.` paths yourself for that shape. Links in the response, such as a `next` URL, are never followed; every request is built from the base URL and `path`.

## Query parameters and headers

`params` adds fixed query parameters to every request, for filters that do not change from page to page. The paging parameters are added next to them.

`headers` sets headers without secrets for every request. They are merged over the `default_headers` of the `RestApiConnConfig`; for a header set in both places, the connector's value wins.

```yaml
connectors:
-   name: open_work_orders
    path: /api/work-orders
    params:
        status: open
        plant: north
    headers:
        Accept: application/json
```

Every request of this connector carries `status=open&plant=north`. `params` go in the query string whatever the `method`.

### Request body

`body` sends a body with every request: a mapping as JSON, a string as written. A `GET` connector cannot have one. Set the `Content-Type` of a string body in `headers`.

```yaml
connectors:
-   name: open_work_orders
    path: /api/work-orders/search
    method: POST
    body:
        filter: {status: open, plant: north}
```

A body can hold variables like `path` and `params`; see [One connector, many values](#one-connector-many-values).

## Timeouts, retries and TLS

| Field | Default | Meaning |
|---|---|---|
| `method` | `GET` | HTTP method |
| `timeout` | `null` | Seconds to wait for the API; `null` waits without limit |
| `retries` | `0` | How many times a request is retried after a connection error or a status in `retry_status_forcelist`. `0` fails on the first error. |
| `retry_backoff_factor` | `0.1` | Scales the pause between retries |
| `retry_status_forcelist` | `[429, 500, 502, 503, 504]` | Status codes that trigger a retry |
| `verify` | `true` | Check the TLS certificate of the API |

Set a `timeout`: without one, a request to an API that stops answering waits forever. Retries follow the rules of urllib3, which retries on a status code only for idempotent methods such as `GET`, not for `POST`.

For an API that limits its request rate, set `retries` above `0`. A `429` is then retried, and when the response carries a `Retry-After` header GraFlo waits that long before the next attempt. GraFlo does not pace its requests otherwise.

## Session tokens (`carry_params`)

Some search APIs return a session token with the first page and expect it back as a query parameter on the pages that follow. `carry_params` maps the name of that query parameter to the path of the token in the response:

```yaml
pagination:
    request:
        strategy: offset
        limit_param:
        carry_params:
            results_id: 0.results_id
    response:
        records_path: 0.results
        next_offset_path: 0.next_offset
```

If the first response is `[{"results_id": "s-81", "results": [...], "next_offset": 100}]`, the second request carries `offset=100&results_id=s-81`. The value is read again from every page, so a token that changes stays current.

While `carry_params` is empty, GraFlo looks in each response for the fields `results_id`, `scroll_id`, `pit_id` and `search_id`, at the top level of an object body or under `0.` of an array body. Each one it finds is sent back under its own name on every later request. A field named `result_id` is not treated as a token. Set `carry_params` when the parameter name differs from the field name, or when the token sits elsewhere in the response.

## Row annotations

`row_annotations` adds constant fields to every record that the connector reads. A field that the record already has keeps its own value. Start the names with `_` so that they do not collide with the fields of the API. Fields copied by `batch_metadata_paths` also yield to the record's own fields, and take precedence over `row_annotations`.

A typical use: an endpoint returns links between several kinds of things as uniform `source` and `target` pairs, with nothing that says what kind each end is. Give each kind of link its own connector, stamp the types on its records, and let a [vertex router](../glossary.md#vertex-router) step read the type from the stamped field:

```yaml
bindings:
    connector_templates:
    -   name: relations_base
        path: /api/relations
        resource_name: relations
        conn_proxy: maintenance_api
        pagination:
            request:
                page_size: 200
            response:
                records_path: data
                has_more_path: has_more
    connectors:
    -   name: sensors_on_machines
        base: relations_base
        params: {kind: installed_on}
        row_annotations: {_src_type: sensor, _tgt_type: machine, _rel: installed_on}
    -   name: machines_on_lines
        base: relations_base
        params: {kind: part_of}
        row_annotations: {_src_type: machine, _tgt_type: production_line, _rel: part_of}
```

```yaml
ingestion_model:
    resources:
    -   name: relations
        pipeline:
        -   vertex_router: {type_field: _src_type, role: src, from: {id: source}}
        -   vertex_router: {type_field: _tgt_type, role: tgt, from: {id: target}}
        -   edge: {source_role: src, target_role: tgt, relation_field: _rel}
```

A record `{"source": "TMP-12", "target": "SN-4471"}` from the first connector becomes a `sensor`, a `machine` and an `installed_on` edge between them. The two connectors share their path, resource, label and pagination through a template, described next. Connectors that differ only in a value they send can also be one connector; see [One connector, many values](#one-connector-many-values).

`row_annotations` works on API and Kafka connectors. File, table and SPARQL connectors reject a non-empty value.

## Connector templates

The example above declares its shared settings once, under `connector_templates`, and each connector refers to them with `base:`. A connector made from a template gets every field of the template, with these rules:

- `params`, `row_annotations` and `headers` are merged key by key; the connector's keys win.
- Every other field, such as `pagination`, is replaced as a whole when the connector sets it.
- A template's `conn_proxy` adds a `connector_connection` row for each connector made from it, so such a connector needs a `name`. A row you write yourself for that connector wins, and the connector may also set its own `conn_proxy`.

Templates are expanded when the bindings are loaded. A `conn_proxy` at the top level of `bindings` is the label for every connector that has no `connector_connection` row.

## One connector, many values

Many APIs return one kind of record per request and take the kind as a request value: `/objects?class=person`. Declare one connector with `values`, and mark where each value goes with `{name}`:

```yaml
connectors:
-   name: objects
    path: /objects
    params: {class: "{cls}"}
    values: {cls: [person, organization, place]}
    resource_name: objects
```

```yaml
resources:
-   name: objects
    pipeline:
    -   vertex_router: {type_field: cls, from: {id: id}}
```

- GraFlo makes one paginated request per value, in the order listed. With several variables it makes one request per combination, the last variable varying fastest.
- Every record carries the value it was fetched with, here `cls`, unless it has a field of that name.
- The resource decides what a record becomes. Here the router sends each record to the class its `cls` names. When the API's names differ from the schema's, a `type_map` on the router translates them.
- It stays one connector: one name, one hash, one watermark, which is the largest over all its requests. A run `limit` counts records over all requests.
- `values` combine with `parent`: each value is filled in first, then one request is made per parent record. A variable cannot be both a value and a parent field, nor a `row_annotations` key.

The relations example under [Row annotations](#row-annotations) becomes one connector. The routers map each kind of link to its two classes:

```yaml
connectors:
-   name: relations
    path: /api/relations
    params: {kind: "{kind}"}
    values: {kind: [installed_on, part_of]}
    resource_name: relations
```

```yaml
pipeline:
-   vertex_router:
        type_field: kind
        role: src
        from: {id: source}
        type_map: {installed_on: sensor, part_of: machine}
        type_map_only: true
-   vertex_router:
        type_field: kind
        role: tgt
        from: {id: target}
        type_map: {installed_on: machine, part_of: production_line}
        type_map_only: true
-   edge: {source_role: src, target_role: tgt, relation_field: kind}
```

### Where variables go

| Connector | Every `{name}` must be declared | Only declared names are filled |
|---|---|---|
| API | `path`, `params` | `body` |
| SPARQL | `rdf_class`, `graph_uri` | `sparql_query` |

In a body or a query, braces are syntax: JSON, GraphQL and SPARQL all use them. A `{name}` that is not declared is sent as written, and a declared name is filled wherever it appears. In `path`, `params`, `rdf_class` and `graph_uri`, an undeclared `{name}` is refused when the bindings load.

- A value placed in `path` is percent-encoded.
- A param or JSON body value that is exactly `"{name}"` keeps the value's type, so `top: "{top}"` with `top: [10]` sends the number `10`.
- Every declared variable must be used somewhere.

A SPARQL connector reads one class per value the same way:

```yaml
connectors:
-   name: things
    endpoint_url: https://example.org/sparql
    rdf_class: "http://example.org/onto#{cls}"
    values: {cls: [Person, Organization]}
```

### Removing a class

When an evolution removes a class, through `remove_vertices` or `project_manifest`, GraFlo routes each value through the routers of the connector's resources. A value whose records went only to removed classes is dropped from `values`, and a connector left without values is dropped. A connector whose `row_annotations` fix a router's field is dropped the same way. A value that reached no class before is kept, and so is a connector whose router field an earlier transform may rewrite.

## One request per parent record

Some endpoints need a value from another endpoint's records: the messages of each channel, the comments of each issue. Give the connector a `parent`: the name of another API connector in the same bindings, and the `fields` to read from each of its records. Each field fills `{field}` in the child's `path`, `params` and `body`:

```yaml
connectors:
-   name: channels
    path: /conversations.list
    pagination:
        request: {strategy: cursor}
        response: {records_path: channels, cursor_path: response_metadata.next_cursor}
-   name: messages
    path: /conversations.history
    params: {channel: "{channel}"}
    parent: {connector: channels, fields: {channel: id}}
    pagination:
        request: {strategy: cursor}
        response: {records_path: messages, cursor_path: response_metadata.next_cursor}
```

- GraFlo pages through `channels`, then makes one paginated `messages` request per channel record.
- Every child record carries the fields it was fetched with (here `channel`), unless it already has a field of that name, so a message can be linked to its channel.
- A parent record that lacks one of the fields is skipped. To fetch the replies of threaded messages only, read `thread_ts` from `messages`: messages without it get no request.
- Fields fill templates by the rules in [Where variables go](#where-variables-go).
- Every `{name}` in `path` and `params` must be declared in `fields` or `values`. The parent must be an API connector, and parents cannot form a cycle; anything else is refused when the bindings load.
- Without its own `conn_proxy` mapping, the child uses its parent's connection. It also takes the parent's `headers`, `timeout`, `retries` and TLS settings unless it sets them.
- Parents chain: `replies` can name `messages`, which names `channels`.
- The parent is fetched again for each child connector that names it, so a resource bound to the parent and one bound to the child read the parent twice.

## Resuming where the last run stopped

A run reads every record the endpoint returns. Re-reading records already in the graph is safe, because each one is upserted by its identity, but it is slow on an API with a rate limit. A `watermark` lets a run start where the previous one stopped:

```yaml
-   name: work_orders_api
    path: /api/work-orders
    resource_name: work_orders
    params:
        q: "plant = 'P1' order by updated"
    watermark:
        field: updated
        param: q
        template: "plant = 'P1' and updated >= '{value}' order by updated"
```

- `field` is the dot path of a value on each record that grows over time, such as a modification time.
- `param` is the query parameter that carries the value on the next run.
- `template` is the text of that parameter, with `{value}` where the value goes. Without a template the bare value is sent.
- `format` is an optional strftime pattern, for an API whose query language takes another time form than its records carry. The value is read as ISO 8601 (with a `Z`, `+00:00` or `+0000` offset, or none for UTC, and any fractional seconds) or, when it is a number, as epoch seconds, and rendered in UTC before the template: with `format: "%Y-%m-%d %H:%M"`, `2026-10-15T15:34:00.000+0000` is sent as `2026-10-15 15:34`. An unknown directive is refused when the manifest loads. Without a format the value is sent as stored.

While it reads, the data source keeps the largest `field` value among the records it has returned, as `high_water`. Values compare as numbers when both parse as numbers, and as text otherwise, so write timestamps in one sortable form, such as ISO 8601 in one time zone. GraFlo stores nothing between runs: you keep the value, and you hand it back with a [runtime connector update](runtime_updates.md) before the next run.

```python
from graflo.architecture.contract.bindings import ConnectorUpdate

source = registry.get_data_sources("work_orders")[0]
# ... after the run:
last = source.high_water

connector = bindings.get_connectors_for_resource("work_orders")[0]
bindings.apply_connector_update(
    ConnectorUpdate(
        connector="work_orders_api",
        params={**connector.params, **connector.watermark.render(last)},
    )
)
```

Use `>=` rather than `>` in the template. Two records can share the last value across a page boundary; `>=` reads one of them again, which the upsert absorbs, while `>` would skip it.

## Errors

- An HTTP error, a connection failure that outlasts the retries, or a body that is not JSON raises a `requests.RequestException` and ends the ingestion, on whichever page it happens. Batches written before the failure stay in the graph.
- An object body with no `records_path`, set or detected, raises a `ValueError`.
- Some APIs answer status 200 and report the failure in the body, as in `{"ok": false, "error": "channel_not_found"}`. With `ok_path` or `error_path` set, such a body raises an `APIBodyError` (from `graflo.data_source.api_response`) whose `code` is the value at `error_path`, on whichever page it happens; it is never read as an empty last page.
- A connector whose label has no registered configuration fails the run before anything is read, with a `ValueError` that names the resource and the connector. With `IngestionParams(strict_registry=False)` it is skipped with a warning in the log and the other connectors run as usual.

## What to read next

- [API sources from environment variables (example 12)](../../examples/api-env-config/index.md): several APIs, each configured from its own variables.
- [Runtime connector updates](runtime_updates.md): change a connector's fields after the manifest is loaded.
- [Kafka connector](kafka_connector.md): read JSON messages from Kafka topics, with the same labels and providers.
