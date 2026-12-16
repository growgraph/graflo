# How do I read a drawing of my manifest?

A manifest is easier to check in a picture than in YAML: a relation that points
the wrong way or a field missing from an identity stands out at once.
`graflo plot` draws a manifest as a few figures, each answering one question
about it. This one answers *which types connect, and how?*

![Two vertex types, person and institution: person to institution named alumnus_of and employed_by, institution to person named employs, and a loop collaborates_with on person](../assets/plot/vertices.svg)

This guide draws every figure, says what question each one answers, and
explains every shape and colour. The figures on this page are drawn from the
[examples](../examples/index.md), and the hierarchy figure from a small schema
with a class hierarchy, since no example declares one.

## What you need

- GraFlo with the `plot` extra (`pip install "graflo[plot]"`); see
  [Installation](../getting_started/installation.md).
- A manifest with a `schema` and an `ingestion_model`.

## Draw the figures

```bash
graflo plot manifest.yaml -o figures/ --output-format svg
```

`--output-format` is `svg`, `pdf` (the default), `png`, `html` or `dot`. `html`
writes one page per figure that you open in a browser and zoom into: the wheel
zooms, dragging moves the view, and *Fit* shows the whole figure again. The page
works offline and loads nothing from the network. `--only` draws only the
figures you name; it is repeatable:

```bash
graflo plot manifest.yaml -o figures/ --only vertices --only properties
```

Each file is named `<schema>-v<version>.<figure>[.<part>].<ext>`, so
`hr-v1.0.0.vertices.svg` is the `vertices` figure of version 1.0.0 of the schema
`hr`. A schema without a version drops `-v<version>`.

## What does each figure answer?

### Which types connect, and how? (`vertices`)

The figure at the top of this page. Each **vertex type** is a blue ellipse, and
an arrow joins two types when the schema declares an edge from the first to the
second. The arrow is named by its relations.

One arrow stands for *every* relation in that direction, so a pair of types
joined by many relations still reads as one line. It lists up to three relation
names, then `+k more`, and is drawn wider the more relations it carries; above,
`alumnus_of` and `employed_by` share an arrow. Two more conventions:

- a name in brackets, such as `[relation]`, is the document field the relation
  is read from, not a relation the schema declares;
- `[key]` says the relation comes from a key of the document.

### Every relation on its own line (`relations`)

The same figure with one arrow per relation. It is drawn only on request
(`--only relations`), because a schema with many relations per pair makes it
large:

![The same schema with one arrow per relation: alumnus_of and employed_by drawn apart](../assets/plot/relations.svg)

### Which type is a kind of which? (`hierarchy`)

Vertex types in rings around a centre, by `subclass_of`. An arrow with an open
head points from a subclass to its superclass, so each ring holds the types one
step further from the centre. A superclass outside the schema, named by an IRI,
is a dashed ellipse labelled with the last part of the IRI. Relations are drawn
in grey across the rings, one arrow per pair of types as in `vertices`:

![agent under the external class Agent, person and organisation under agent, keeper under person; mammal and bird under animal; enclosure under the external class Place; keeper feeds animal, animal lives_in enclosure, person works_for organisation](../assets/plot/hierarchy.svg)

When the schema's hierarchy is several trees, as here, their tops sit on the
first ring around an empty centre. `--root` puts one type at the centre
instead:

```bash
graflo plot manifest.yaml -o figures/ --only hierarchy --root person
```

The figure is drawn only for a schema that declares `subclass_of`, and always
with the `twopi` engine. `--only hierarchy` on a schema without one stops with
an error; `--only vertices --engine twopi` draws its types in rings instead.

### What identifies each type? (`properties`)

Each vertex type with its properties. The **identity**, the properties that make two
records the same vertex, sits in the grey *identity* box as orange square boxes;
every other property is a rounded box:

![instrument with identity sid and properties isin and name; issuer with identity iid and properties lei and name](../assets/plot/properties.svg)

A schema with more than 400 vertex types and properties is drawn one file per vertex
type, `properties.<vertex>`, since one picture that size would be unreadable.

### Which resource writes which type? (`sources`, `sources_detailed`)

Every resource, drawn as a purple cylinder, linked to the vertex types it
touches. Each link is named by the steps that make it: `vertex` when the
resource writes the type, `edge` when it writes edges that end there.

![The resources issuers, links and instruments, each linked to the vertex types it writes](../assets/plot/sources.svg)

`sources_detailed` draws the same, one file per resource
(`sources_detailed.<resource>`).

### What does a resource do with each record? (`resources`)

One resource's pipeline as a tree, one file per resource
(`resources.<resource>`). The root takes a record and every step below it runs
on that record:

![The relations pipeline: a descend step running two vertex routers, for the source and the target, and an edge step](../assets/plot/resources.svg)

Each step is labelled with its settings. The shape says what kind of step it is:

| Shape | Step |
|---|---|
| white box | descend: runs the steps below it, on the record or on a part of it |
| blue ellipse | vertex: writes a vertex |
| green arrow box | edge: writes an edge |
| pale orange box with cut corners | vertex router: writes a vertex whose type the record names |
| grey parallelogram | transform: changes values before they are written |

## What do the colours mean?

A figure with more than one kind of node carries a dashed **legend** with one
sample of each. A colour means the same thing in every figure:

| Colour | Shape | Meaning |
|---|---|---|
| blue | ellipse | a vertex type; in a resource tree, a vertex step |
| white, dashed border | ellipse | a superclass outside the schema (`hierarchy`) |
| orange | square box | an identity property |
| pale blue-grey | rounded box | any other field |
| purple | cylinder | a resource |

An identity property and any other field differ in shape as well as colour, so they
stay apart in print. Relation names are set small and grey beside their arrow,
so the types read first.

## How do I see which types come first? (`--color-by-level`)

In `vertices` and `relations`, `--color-by-level` fills each type by its
**level**, and the legend names each colour:

```bash
graflo plot manifest.yaml -o figures/ --only vertices --color-by-level
```

![person in level 0, institution and vehicle in level 1](../assets/plot/levels.svg)

A level counts how far a type sits from the types nothing points to:

- **level 0** holds the types no edge from another level points to;
- every other type is one level past its deepest predecessor;
- types that reach each other through edges (a cycle) share one level.

Level colours never reuse a type colour, so a figure coloured by level cannot be
mistaken for one coloured by type. `--group-by-level` instead draws a labelled
box around each level, and the two can be combined. To thin a large figure,
`--prune-leaves` leaves out types with no outgoing and at most one incoming
edge, and `--edges-only` leaves out types no edge reaches.

## What if a figure is slow to draw?

`dot`, the default layout engine, ranks the graph as a hierarchy. On a dense
schema it can take a long time, and the command logs a warning naming the
figure. `--engine sfdp` places the types by force instead and lays out a dense
graph in seconds:

```bash
graflo plot manifest.yaml -o figures/ --only relations --engine sfdp
```

`--engine` also takes `neato` (a slower force layout) and `twopi` (rings around
a centre). A PNG takes time in proportion to its area, so a large figure is
quicker as `svg` or `pdf`, or as `png` at a lower `--output-dpi`.

## What if a figure is too wide to read?

A layered figure of a type with many neighbours spreads them along one rank, and
can come out many times wider than tall. When a `pdf` or `png` comes out ten
times longer one way than the other, the command still writes it and logs a
warning naming the figure. Two ways to get a readable figure:

- write it as `svg` or `html` and zoom into it;
- add `--unflatten`, which stacks the neighbours in up to five rows instead of
  one:

```bash
graflo plot manifest.yaml -o figures/ --only vertices --unflatten
```

`--unflatten` applies to `vertices`, `relations`, `resources`, `sources` and
`sources_detailed`, and only with the default `dot` engine, since the other
engines draw no ranks. The `properties` figure stacks the properties of a type with
many of them without it.

## What if a figure is too large to draw?

Graphviz runs inside Python as WebAssembly, and its layout needs stack in
proportion to how deep the graph is. A very large schema can need more than the
WebAssembly stack allows. The command then reports the figure:

```text
figure properties not drawn: Graphviz ran out of stack laying out a graph of …
Error: not drawn: properties. Leave a figure out with --only, …
```

It still draws the other figures and exits with status 1. To get the figure
anyway, write its DOT source and lay it out with a native Graphviz:

```bash
graflo plot manifest.yaml -o figures/ --only properties --output-format dot
dot -Tsvg figures/<schema>-v<version>.properties.dot -o properties.svg
```

## What to read next

- [Creating a manifest](../getting_started/creating_manifest.md): the blocks these figures draw.
- [Vertex identity](../concepts/schema/vertex_identity.md): what makes a field an identity property.
- [Ingesting CSV files](../examples/csv-two-resources/index.md): the first example, with its figures.
