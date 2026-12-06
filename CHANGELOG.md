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
- `read()` treated a cached falsy value (`{}`, `0`, `''`, `None`) as a
  miss (`if not res`), so an empty dict was re-read on every access. A
  DbObj whose property reads such a key from `__init__` (ak-user's
  `stars` on an empty `/rewards/stars`) paid one GetItem per object built.
  The cache now checks membership; `reload=True` still forces a read.
- `refresh(key)` and `delete(key)` evict the full-path entry too, so the
  relative and absolute spellings of a key flush the same cache entry.
  `refresh(key)` on a key that was never cached is now a no-op instead of
  raising `KeyError`.

## 1.1.0 (2026-09-13)

- User (business-key) indexes: `db.set(key, value, index={...})` and
  `db.folder(f).by(name)`.
- DynamoDB reads a single object with GetItem instead of Query.
