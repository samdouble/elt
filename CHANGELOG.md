# Changelog

## [0.2.0](https://github.com/samdouble/elt/compare/v0.1.0...v0.2.0) (2026-12-20)


### Features

* brought ELT from one of my other projects ([e939a94](https://github.com/samdouble/elt/commit/e939a94633118dd4fecb798aff22fa84735a3a22))
* remove New Relic from image ([d9357d6](https://github.com/samdouble/elt/commit/d9357d6ac9b8763483532f365abf372aec947259))


### Documentation

* improve documentation on how to use the image ([69c5c54](https://github.com/samdouble/elt/commit/69c5c5422dcfa7a294434a329c090ee38b7d6ddd))

## 0.1.0 (2026-12-20)


### Features

* specify which collections to sync instead of all of them
* allow passing ignored fields
* configure the cursor on a per-collection basis
* remove DynamoDB-related code
* allow specifying merge keys
* move mongo_url secret in the SSM secret


### Bug Fixes

* compare Mongo watermarks as datetimes
* fix connection to MongoDB
* prevent out-of-memory error on a full scan
* prevent going over the time limit by batching syncs
* do not use no_cursor_timeout on a M0 cluster
* do not explode nested documents in different tables
* fix an issue where the ELT could not load the saved state
