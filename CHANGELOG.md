# Changelog

## Unreleased

- Configure read and write chunk sizes with `TransferConfig::chunk_size` (8 MiB by default).
- Require immutable source files throughout listing and copying; remove conditional source reads, change detection and `Error::SourceChanged`.
- Count copies as complete when the destination writer closes successfully; remove destination read-back verification, `Error::VerificationFailed`, and destination read/stat permission requirements.
- Support folder transfers using OpenDAL operators, including local directories and S3, through the existing engine, progress and report APIs.
- Preserve metadata supported by the destination operator; keep absolute filesystem paths in local reports.

## 0.1.2

- Release the current transfer implementation with OpenDAL 0.59.5 as the minimum supported version.
