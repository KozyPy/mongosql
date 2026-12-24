from datetime import datetime, timezone
import fastmongosql
from fastmongosql import ObjectId


def test_insert_find_update_delete(users):
    r = users.insert_one({"name": "Aman", "age": 21})
    assert r.inserted_id is not None
    assert users.count_documents({}) == 1
    doc = users.find_one({"name": "Aman"})
    assert doc["age"] == 21
    users.update_one({"name": "Aman"}, {"$inc": {"age": 1}})
    assert users.find_one({"name": "Aman"})["age"] == 22
    res = users.delete_one({"name": "Aman"})
    assert res.deleted_count == 1
    assert users.count_documents({}) == 0


def test_operators(users):
    users.insert_many([
        {"name": "A", "age": 10, "tags": ["x", "y"]},
        {"name": "B", "age": 20, "tags": ["y"]},
        {"name": "C", "age": 30},
    ])
    assert {d["name"] for d in users.find({"age": {"$gte": 20}})} == {"B", "C"}
    assert {d["name"] for d in users.find({"tags": "y"})} == {"A", "B"}
    assert {d["name"] for d in users.find({"tags": {"$in": ["x"]}})} == {"A"}
    assert users.count_documents({"age": {"$exists": False}}) == 0
    assert users.count_documents({"city": {"$exists": False}}) == 3
    assert {d["name"] for d in users.find({"$or": [{"age": 10}, {"name": "C"}]})} == {"A", "C"}


def test_nested_and_projection(users):
    users.insert_one({"name": "A", "address": {"city": "Pune", "zip": 411001}, "scores": [1, 2, 3]})
    doc = users.find_one({"name": "A"}, {"address.city": 1, "_id": 0})
    assert doc == {"address": {"city": "Pune"}}
    assert users.find_one({"address.city": "Pune"})["name"] == "A"


def test_indexes_and_explain(users):
    users.insert_many([{"n": i} for i in range(5)])
    users.create_index("n")
    assert any(idx["name"] != "_id_" and not idx["array"] for idx in users.list_indexes())
    # index should be used
    plan = users.database._backend.fetchall(
        "EXPLAIN QUERY PLAN SELECT doc FROM %s WHERE json_extract(doc, '$.n') >= 3"
        % users._table()
    )
    assert any("USING INDEX" in str(row) or "SEARCH" in str(row) for row in plan)


def test_unique_index(users):
    users.create_index("email", unique=True)
    users.insert_one({"email": "a@b.com"})
    import pytest
    with pytest.raises(fastmongosql.DuplicateKeyError):
        users.insert_one({"email": "a@b.com"})


def test_array_index(users):
    users.insert_many([{"tags": ["a", "b"]}, {"tags": "a"}, {"tags": ["c"]}])
    users.create_index("tags", array=True)
    names = [d for d in users.find({"tags": "a"})]
    assert len(names) == 2
    # range via array index
    users2 = users.database["nums"]
    users2.insert_many([{"vals": [1, 5]}, {"vals": 3}, {"vals": [10]}])
    users2.create_index("vals", array=True)
    assert users2.count_documents({"vals": {"$gte": 5}}) == 2


def test_aggregation(users):
    users.insert_many([
        {"city": "Pune", "age": 20},
        {"city": "Pune", "age": 30},
        {"city": "Delhi", "age": 25},
    ])
    res = users.aggregate([
        {"$group": {"_id": "$city", "n": {"$sum": 1}, "avg": {"$avg": "$age"}}},
        {"$sort": {"n": -1}},
    ])
    assert {r["_id"]: r["n"] for r in res} == {"Pune": 2, "Delhi": 1}


def test_update_operators(users):
    users.insert_one({"name": "A", "scores": [1, 2, 3], "meta": {"x": 5}})
    users.update_one({"name": "A"}, {"$set": {"meta.y": 7}, "$inc": {"meta.x": 2}})
    doc = users.find_one({"name": "A"})
    assert doc["meta"] == {"x": 7, "y": 7}
    users.update_one({"name": "A"}, {"$push": {"scores": {"$each": [4, 5], "$slice": -3}}})
    assert users.find_one({"name": "A"})["scores"] == [3, 4, 5]
    users.update_one({"name": "A"}, {"$pull": {"scores": {"$gte": 4}}})
    assert users.find_one({"name": "A"})["scores"] == [3]


def test_upsert(users):
    res = users.update_one({"name": "Z"}, {"$set": {"age": 9}}, upsert=True)
    assert res.upserted_id is not None
    assert users.find_one({"name": "Z"})["age"] == 9


def test_types(users):
    oid = ObjectId()
    now = datetime.now(timezone.utc)
    users.insert_one({"_id": oid, "created": now, "blob": b"abc"})
    doc = users.find_one({"_id": oid})
    assert doc["_id"] == oid
    assert doc["created"] == now
    assert doc["blob"] == b"abc"


def test_transaction(users, db):
    with db.transaction():
        users.insert_one({"name": "T"})
        assert users.count_documents({}) == 1
    assert users.count_documents({}) == 1


def test_cursor(users):
    users.insert_many([{"i": i} for i in range(5)])
    cur = users.find({}).sort("i", 1).skip(1).limit(2)
    assert [d["i"] for d in cur] == [1, 2]


def test_aggregation_unwind(users):
    users.insert_one({"name": "A", "items": [{"q": 1}, {"q": 2}]})
    res = users.aggregate([{"$unwind": "$items"}, {"$sort": {"items.q": 1}}])
    assert [r["items"]["q"] for r in res] == [1, 2]
