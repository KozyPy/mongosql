# fastmongosql

MongoDB-style document API on top of SQL. Use SQLite by default, or PostgreSQL
(including Supabase, Neon, Railway, Render, RDS, and other hosted Postgres
services) for production. Documents are stored as JSON, queries are compiled to
SQL, and indexes are real SQL indexes.

## Install

```bash
pip install fastmongosql
# optional PostgreSQL / Supabase support
pip install "fastmongosql[postgres]"
```

## Quick start

```python
from fastmongosql import connect

db = connect("app.db")          # SQLite file, zero setup
users = db["users"]

users.insert_one({"name": "Aman", "age": 21, "tags": ["py", "db"]})
users.insert_many([
    {"name": "Neha", "age": 17},
    {"name": "Ravi", "age": 30, "city": "Delhi"},
])

print(list(users.find({"age": {"$gte": 18}}).sort("age", -1)))
users.update_one({"name": "Aman"}, {"$inc": {"age": 1}, "$push": {"tags": "sql"}})
users.create_index("age")
```

## Supabase / hosted PostgreSQL

```python
db = connect(
    "postgresql://postgres:PASSWORD@db.PROJECT.supabase.co:5432/postgres?sslmode=require"
)
```

Any `postgresql://` URL works (Neon, Railway, Render, RDS, ...).

## Features

- MongoDB-style CRUD: `insert_one/many`, `find`, `find_one`, `update_one/many`,
  `replace_one`, `delete_one/many`, `count_documents`, `distinct`
- Query operators: `$eq $ne $gt $gte $lt $lte $in $nin $exists $and $or $nor
  $not $regex $size $all $elemMatch $type $mod`
- Update operators: `$set $unset $inc $mul $min $max $rename $push $pop $pull
  $pullAll $addToSet $setOnInsert $currentDate`
- Aggregation pipeline: `$match $project $addFields/$set $unset $sort $limit
  $skip $count $unwind $group $replaceRoot/$replaceWith`
- Indexes: single-field, compound, unique, and multi-key (array) indexes
- Transactions: `with db.transaction(): ...`
- Extended types: `ObjectId`, `datetime`, `bytes`
- Zero dependencies for SQLite; optional `psycopg` for PostgreSQL

## Semantics notes

Indexed scalar fields use scalar-only (fast) semantics. Array fields should use
`create_index("field", array=True)` for fast membership and range queries.
Unindexed queries implement full MongoDB-style array semantics. See the docs in
`examples/` for details.

## License

MIT
