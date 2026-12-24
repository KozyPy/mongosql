# fastmongosql

> **MongoDB-style document API on top of SQL.** Zero-config SQLite by default, production-ready PostgreSQL (Supabase, Neon, Railway, Render, RDS) for scale. Write JSON documents, query with familiar MongoDB operators, and get real SQL index speed.

[![PyPI version](https://badge.fury.io/py/fastmongosql.svg)](https://pypi.org/project/fastmongosql/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/fastmongosql.svg)](https://pypi.org/project/fastmongosql/)
[![PyPI - Downloads](https://img.shields.io/pypi/dm/fastmongosql.svg)](https://pypi.org/project/fastmongosql/)
[![GitHub license](https://img.shields.io/github/license/KozyPy/mongosql)](https://github.com/KozyPy/mongosql/blob/main/LICENSE)
[![CI](https://github.com/KozyPy/mongosql/actions/workflows/ci.yml/badge.svg)](https://github.com/KozyPy/mongosql/actions/workflows/ci.yml)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

## 🚀 Why fastmongosql?

| | MongoDB | SQLite / PostgreSQL | fastmongosql |
|---|---|---|---|
| **Schema** | Flexible JSON | Flexible JSON | ✅ Flexible JSON |
| **Query language** | MongoDB operators | SQL | ✅ MongoDB operators → SQL |
| **Setup** | Server + connection string | Zero-config file | ✅ Zero-config file |
| **Indexes** | Automatic | Manual SQL | ✅ Real SQL indexes |
| **ACID transactions** | Yes | Yes | ✅ Yes |
| **Dependencies** | Heavy driver | Built-in (`sqlite3`) | ✅ Zero deps (SQLite) |
| **Hosting cost** | Managed DB expensive | Cheap / free | ✅ Cheap / free |

Get MongoDB-like ease of use with SQL durability, ACID transactions, and near-zero infrastructure cost.

## 📦 Install

```bash
# SQLite only — zero dependencies, works everywhere
pip install fastmongosql

# With PostgreSQL / Supabase / Neon / Railway support
pip install "fastmongosql[postgres]"
```

## ⚡ Quick Start

```python
from fastmongosql import connect

# SQLite — zero setup, single file
db = connect("app.db")
users = db["users"]

# Insert documents (MongoDB-style)
users.insert_one({"name": "Aman", "age": 21, "tags": ["py", "db"]})
users.insert_many([
    {"name": "Neha", "age": 17, "city": "Pune"},
    {"name": "Ravi", "age": 30, "city": "Delhi"},
])

# Query with MongoDB operators
results = list(
    users.find({"age": {"$gte": 18}})
    .sort("age", -1)
    .limit(10)
)

# Update with operators
users.update_one(
    {"name": "Aman"},
    {"$inc": {"age": 1}, "$push": {"tags": "sql"}}
)

# Create real SQL index for fast queries
users.create_index("age")

# Aggregation pipeline
stats = users.aggregate([
    {"$match": {"age": {"$gte": 18}}},
    {"$group": {"_id": "$city", "count": {"$sum": 1}, "avg_age": {"$avg": "$age"}}},
    {"$sort": {"count": -1}},
])
```

## 🐘 Supabase / Hosted PostgreSQL

```python
db = connect(
    "postgresql://postgres:PASSWORD@db.PROJECT.supabase.co:5432/postgres?sslmode=require"
)
users = db["users"]
# Same API — works with Supabase, Neon, Railway, Render, RDS, and any PostgreSQL.
```

Any `postgresql://` URL works. No code changes needed when switching from SQLite to PostgreSQL.

## 🔍 Query Operators

| Operator | Meaning | Example |
|---|---|---|
| `$eq` | Equal | `{"age": 21}` or `{"age": {"$eq": 21}}` |
| `$ne` | Not equal | `{"age": {"$ne": 21}}` |
| `$gt` / `$gte` | Greater than / equal | `{"age": {"$gte": 18}}` |
| `$lt` / `$lte` | Less than / equal | `{"age": {"$lt": 18}}` |
| `$in` / `$nin` | In / not in list | `{"city": {"$in": ["Delhi", "Pune"]}}` |
| `$exists` | Field exists | `{"city": {"$exists": True}}` |
| `$and` / `$or` / `$nor` | Logical combinators | `{"$or": [{"age": 10}, {"city": "Delhi"}]}` |
| `$not` | Negation | `{"age": {"$not": {"$gte": 18}}}` |
| `$regex` | Regex match | `{"name": {"$regex": "^A", "$options": "i"}}` |
| `$size` | Array size | `{"tags": {"$size": 2}}` |
| `$all` | Array contains all | `{"tags": {"$all": ["py", "db"]}}` |
| `$elemMatch` | Array element matches | `{"scores": {"$elemMatch": {"$gte": 80}}}` |
| `$type` | Field type | `{"age": {"$type": "number"}}` |
| `$mod` | Modulo | `{"age": {"$mod": [5, 0]}}` |

## ✏️ Update Operators

`$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$rename`, `$push`, `$pop`, `$pull`, `$pullAll`, `$addToSet`, `$setOnInsert`, `$currentDate`.

## 📊 Aggregation Pipeline

`$match`, `$project`, `$addFields` / `$set`, `$unset`, `$sort`, `$limit`, `$skip`, `$count`, `$unwind`, `$group`, `$replaceRoot` / `$replaceWith`.

## 🔑 Indexes

```python
users.create_index("age")                                    # single field
users.create_index([("city", 1), ("age", -1)])               # compound
users.create_index("email", unique=True)                     # unique
users.create_index("tags", array=True)                       # multi-key for arrays
users.list_indexes()
users.drop_index("age")
```

## 💾 Transactions

```python
with db.transaction():
    users.insert_one({"name": "Aman", "age": 21})
    users.update_one({"name": "Aman"}, {"$inc": {"age": 1}})
```

## 🧩 Extended Types

`ObjectId`, `datetime`, `bytes` (binary) are stored and retrieved natively.

```python
from fastmongosql import ObjectId
from datetime import datetime, timezone

db["events"].insert_one({
    "_id": ObjectId(),
    "created": datetime.now(timezone.utc),
    "payload": b"\x00\x01\x02",
})
```

## 🛠️ API Reference

```python
from fastmongosql import connect, ObjectId, ReturnDocument

db = connect("path/to/db.sqlite3")  # or postgresql:// URL
coll = db["collection_name"]

# CRUD
coll.insert_one(doc)                    -> InsertOneResult
coll.insert_many(docs)                  -> InsertManyResult
coll.find_one(filter)                   -> dict | None
coll.find(filter, projection=..., sort=..., skip=..., limit=...) -> Cursor
coll.update_one(filter, update, upsert=False) -> UpdateResult
coll.update_many(filter, update, upsert=False) -> UpdateResult
coll.replace_one(filter, replacement, upsert=False) -> UpdateResult
coll.delete_one(filter)                 -> DeleteResult
coll.delete_many(filter)                -> DeleteResult
coll.count_documents(filter)            -> int
coll.distinct(field, filter)            -> list

# Indexes
coll.create_index(keys, name=..., unique=False, array=False) -> str
coll.list_indexes()                     -> list[dict]
coll.drop_index(name_or_keys)           -> None
coll.drop_indexes()                     -> None

# Aggregation
coll.aggregate(pipeline)                -> list[dict]

# Transactions
with db.transaction():
    ...

# Commands
db.command({"ping": 1})                 -> dict
db.stats()                              -> dict

db.close()
```

## 📈 Performance

- Queries compile to a **single SQL statement** — no N+1 loops
- **Expression indexes** on JSON fields for fast filtered lookups
- **Multi-key (array) indexes** via side tables for `tags`, `scores`, etc.
- `insert_many` runs in a single transaction
- `WAL` mode + prepared statements on SQLite for concurrent reads

## 🤝 Contributing

Pull requests are welcome! See [CONTRIBUTING](CONTRIBUTING.md) for details.

## 📄 License

MIT — free for personal and commercial use.

---

**Built by [KozyPy](https://github.com/KozyPy)** · [GitHub](https://github.com/KozyPy/mongosql) · [PyPI](https://pypi.org/project/fastmongosql/)
