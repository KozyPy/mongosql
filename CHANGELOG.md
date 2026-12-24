# Changelog

All notable changes to fastmongosql will be documented in this file.

## [0.1.1] - 2026-12-24

### Added
- SEO-optimized README with badges, feature comparison, and full API reference
- `CHANGELOG.md`, `CONTRIBUTING.md`
- Expanded PyPI keywords and classifiers for better discoverability
- GitHub repository topics (19 tags) for improved search ranking
- CI/CD pipeline with automated PyPI publishing on version tags

### Changed
- Bumped version to 0.1.1
- Improved `pyproject.toml` metadata (authors, email, project URLs)

## [0.1.0] - 2026-12-24

### Added
- Initial release of fastmongosql
- MongoDB-style document API on SQLite (zero dependencies)
- PostgreSQL support via `postgresql://` URLs (Supabase, Neon, Railway, Render, RDS)
- CRUD: `insert_one/many`, `find`, `find_one`, `update_one/many`, `replace_one`, `delete_one/many`
- Query operators: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$and`, `$or`, `$nor`, `$not`, `$regex`, `$size`, `$all`, `$elemMatch`, `$type`, `$mod`
- Update operators: `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$rename`, `$push`, `$pop`, `$pull`, `$pullAll`, `$addToSet`, `$setOnInsert`, `$currentDate`
- Aggregation pipeline: `$match`, `$project`, `$addFields`/`$set`, `$unset`, `$sort`, `$limit`, `$skip`, `$count`, `$unwind`, `$group`, `$replaceRoot`/`$replaceWith`
- Indexes: single-field, compound, unique, multi-key (array)
- Transactions via `with db.transaction(): ...`
- Extended types: `ObjectId`, `datetime`, `bytes`
- Cursor with `sort`, `skip`, `limit`, `batch_size`, `projection`
- `count_documents`, `distinct`, `find_one_and_update`, `find_one_and_delete`, `find_one_and_replace`
- `db.command()`, `db.stats()` for MongoDB-compatible admin commands
- PyPI package `fastmongosql`

[0.1.0]: https://github.com/KozyPy/mongosql/releases/tag/v0.1.0
