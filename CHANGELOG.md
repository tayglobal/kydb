# Changelog

## 1.1.1 (2026-12-06)

### Fixed

- `BaseDB.read()` looked the in-memory cache up by full path
  (`base_path + key`) but stored the result under the caller's `key`, so a
  DB opened with a base path (e.g. `dynamodb://table/diesel_gym`), or any
  key read without a leading slash, never got a cache hit. Every read went
  back to the backend; in particular every `db.new(...)` / DbObj read
  re-fetched `/.configs/objdb`, doubling GetItems. Reads now store under
  the full path, the same key `set()` already used.
- `refresh(key)` and `delete(key)` evict the full-path entry too, so the
  relative and absolute spellings of a key flush the same cache entry.
  `refresh(key)` on a key that was never cached is now a no-op instead of
  raising `KeyError`.

## 1.1.0 (2026-09-13)

- User (business-key) indexes: `db.set(key, value, index={...})` and
  `db.folder(f).by(name)`.
- DynamoDB reads a single object with GetItem instead of Query.
