# How mini-fga compiles a model to SQL

`minifga.compiler` translates an authorization model, written in the
[supported subset](../README.md#supported-subset-of-openfga) of the OpenFGA
modeling language, to a Feldera SQL program. Every OpenFGA construct maps to
a small, fixed SQL pattern, so the translation is mechanical: tuples become
rows of a table, relations become views, and recursive relations become
recursive views. Two more views turn the relations into the outputs of the
pipeline.

`mini-fga model transform --file M` prints the program of a model, without
connectors. [`tests/data/drive.sql`](../tests/data/drive.sql) is the program
of the Drive model in [`tests/data/drive.fga`](../tests/data/drive.fga), with
a Redis connector; most examples below come from it, and the tuples from
[`tests/data/drive.fga.yaml`](../tests/data/drive.fga.yaml).

## Tuples are a table

All tuples go into one table. A tuple whose user is an individual, such as
`user:beth`, has an empty `subject_relation`; a tuple whose user is a
userset, such as `group:eng#member`, stores the relation `member` there.

```sql
CREATE TABLE tuples (
    object_type      VARCHAR NOT NULL,
    object_id        VARCHAR NOT NULL,
    relation         VARCHAR NOT NULL,
    subject_type     VARCHAR NOT NULL,
    subject_id       VARCHAR NOT NULL,
    subject_relation VARCHAR NOT NULL,
    PRIMARY KEY (object_type, object_id, relation, subject_type, subject_id, subject_relation)
);
```

The tuple `group:eng#member viewer folder:product` is the row
`('folder', 'product', 'viewer', 'group', 'eng', 'member')`.

## Relations are views

For each relation `r` of each type `t`, the compiler creates a view
`t__r (subject_type, subject_id, object_id)`. It lists every individual user
or agent that has the relation with each object; usersets are expanded. So
`folder__viewer` holds no row for `group:eng#member`, but one row each for
`user:beth` and `agent:summarizer`, the members of the group.

The body of the view follows the relation's definition, construct by
construct:

| Construct | OpenFGA | SQL |
|---|---|---|
| Type | `type document` | A value of `object_type` and `subject_type`; one view per relation of the type. |
| Direct assignment | `[user]` | `SELECT subject_type, subject_id, object_id FROM tuples WHERE object_type = 'document' AND relation = 'viewer' AND subject_type = 'user' AND subject_relation = ''` |
| Userset | `[group#member]` | `SELECT s.subject_type, s.subject_id, t.object_id FROM tuples AS t JOIN group__member AS s ON t.subject_id = s.object_id WHERE t.object_type = 'document' AND t.relation = 'viewer' AND t.subject_type = 'group' AND t.subject_relation = 'member'` |
| Computed relation | `editor` | `SELECT subject_type, subject_id, object_id FROM document__editor` |
| Tuple to userset | `viewer from parent` | `SELECT s.subject_type, s.subject_id, p.object_id FROM document__parent AS p JOIN folder__viewer AS s ON p.subject_id = s.object_id WHERE p.subject_type = 'folder'` |
| Union | `a or b` | `(a) UNION ALL (b)` |
| Intersection | `a and b` | `(a) INTERSECT (b)` |
| Exclusion | `a but not b` | `(a) EXCEPT (b)` |
| Recursion | a relation that depends on itself, such as `viewer from parent` on a folder | `DECLARE RECURSIVE VIEW folder__viewer (...)` before the view, for every relation in the cycle |

When the related object can have several types, such as
`parent: [org, project]`, a tuple to userset becomes one join per type,
combined with UNION ALL. Put together, the viewers of a document compile to:

```sql
-- document#viewer: [user, agent, group#member] or editor or viewer from parent
CREATE LOCAL VIEW document__viewer AS
(
    SELECT subject_type, subject_id, object_id
    FROM tuples
    WHERE object_type = 'document' AND relation = 'viewer'
      AND subject_type IN ('user', 'agent') AND subject_relation = ''
)
UNION ALL
(
    SELECT s.subject_type, s.subject_id, t.object_id
    FROM tuples AS t JOIN group__member AS s ON t.subject_id = s.object_id
    WHERE t.object_type = 'document' AND t.relation = 'viewer'
      AND t.subject_type = 'group' AND t.subject_relation = 'member'
)
UNION ALL
(
    SELECT subject_type, subject_id, object_id FROM document__editor
)
UNION ALL
(
    SELECT s.subject_type, s.subject_id, p.object_id
    FROM document__parent AS p JOIN folder__viewer AS s ON p.subject_id = s.object_id
    WHERE p.subject_type = 'folder'
);
```

The compiler uses UNION ALL, which keeps duplicates: a subject that is a
viewer along two paths, such as through two groups, appears in the view
twice. Duplicates cost little, because Feldera stores such a row once, with a
count of 2, and the `relationships` view at the end removes them, so that
each permission counts once. Recursion needs no help either: Feldera treats
every recursive view as `DISTINCT`, so on cyclic data, such as two groups
that contain each other, the recursion still reaches a fixed point.

## Recursion and mutual recursion

Recursion is everywhere in FGA models: groups nest, folders nest, and
permissions flow down the tree. In the Drive model, `group#member` refers to
itself through `group#member`, and `folder#viewer` through
`viewer from parent`. Feldera evaluates a recursive view to a fixed point,
and keeps the fixed point up to date as tuples change.

Relations can also depend on each other. In this model, an organization
includes the members of its teams, and a team can include all members of an
organization:

```
type org
  relations
    define member: [user, team#member]

type team
  relations
    define member: [user, org#member]
```

Neither view can be computed first, so the compiler declares both, and each
reads the other:

```sql
DECLARE RECURSIVE VIEW org__member (subject_type VARCHAR NOT NULL, subject_id VARCHAR NOT NULL, object_id VARCHAR NOT NULL);
DECLARE RECURSIVE VIEW team__member (subject_type VARCHAR NOT NULL, subject_id VARCHAR NOT NULL, object_id VARCHAR NOT NULL);

CREATE LOCAL VIEW org__member AS
(
    SELECT subject_type, subject_id, object_id
    FROM tuples
    WHERE object_type = 'org' AND relation = 'member'
      AND subject_type = 'user' AND subject_relation = ''
)
UNION ALL
(
    SELECT s.subject_type, s.subject_id, t.object_id
    FROM tuples AS t JOIN team__member AS s ON t.subject_id = s.object_id
    WHERE t.object_type = 'org' AND t.relation = 'member'
      AND t.subject_type = 'team' AND t.subject_relation = 'member'
);

CREATE LOCAL VIEW team__member AS
(
    SELECT subject_type, subject_id, object_id
    FROM tuples
    WHERE object_type = 'team' AND relation = 'member'
      AND subject_type = 'user' AND subject_relation = ''
)
UNION ALL
(
    SELECT s.subject_type, s.subject_id, t.object_id
    FROM tuples AS t JOIN org__member AS s ON t.subject_id = s.object_id
    WHERE t.object_type = 'team' AND t.relation = 'member'
      AND t.subject_type = 'org' AND t.subject_relation = 'member'
);
```

To decide which views to declare, the compiler builds a dependency graph of
the relations and splits it into strongly connected components. A component
with a cycle becomes a group of mutually recursive views; the rest become
plain views, in dependency order.

One kind of cycle is rejected: a relation must not depend on itself through
the right side of `but not`. A definition such as
`define a: [user] but not a` has no consistent answer, and in a larger model
the same problem can hide behind several relations. Database theory calls
the accepted programs *stratified*.

## From relations to the index

The last two views turn the relations into the outputs of the pipeline.
`relationships` combines all relation views into one, with the type and
relation as columns, and removes the duplicates:

```sql
CREATE VIEW relationships AS
SELECT DISTINCT * FROM (
    SELECT CAST('group' AS VARCHAR) AS object_type, object_id, CAST('member' AS VARCHAR) AS relation, subject_type, subject_id
    FROM group__member
    UNION ALL
    SELECT CAST('folder' AS VARCHAR) AS object_type, object_id, CAST('parent' AS VARCHAR) AS relation, subject_type, subject_id
    FROM folder__parent
    UNION ALL
    ...
) AS derived;
```

The casts matter: a string literal has type `CHAR(n)`, and UNION ALL would
pad the shorter names with spaces to the length of the longest. A store
created with `--kafka-topic` adds a Kafka connector to `relationships`, which
sends every change to the view to the topic, one JSON message per change.

The index is a materialized view with a Redis connector, which writes each
row under the value of its key column:

```sql
CREATE MATERIALIZED VIEW permissions
WITH ('connectors' = '[{
    "name": "redis",
    "transport": {
        "name": "redis_output",
        "config": {"connection_string": "redis://localhost:6379/0"}
    },
    "format": {"name": "json", "config": {"key_fields": ["tuple_key"]}}
}]')
AS
SELECT object_type || ':' || object_id || '#' || relation || '@' || subject_type || ':' || subject_id
       AS tuple_key
FROM relationships;
```

That is the whole program. Nowhere does it handle a change: Feldera derives
the incremental version of every view, recursive ones included. When a tuple
is deleted, Feldera retracts exactly the permissions that no longer have a
derivation, and the Redis connector deletes their keys.
