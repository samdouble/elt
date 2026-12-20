# Changelog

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
