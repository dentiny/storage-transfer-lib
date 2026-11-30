# Changelog

## Unreleased

- Support local folder transfers and transfers between local folders and S3 using the existing engine, progress and report APIs.
- Check local file size and modification time around copying and verification; preserve absolute local paths in reports and reject overlapping local roots.
- Preserve local directory names during enumeration and fail explicitly on file paths that OpenDAL cannot preserve.
- Reject local symlink entries and symlinked source or destination paths, including direct `copy_object` calls.

## 0.1.2

- Release the current transfer implementation with OpenDAL 0.59.5 as the minimum supported version.
