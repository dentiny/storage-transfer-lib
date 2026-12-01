# Changelog

## Unreleased

- Count copies as complete when the destination writer closes successfully; remove destination read-back verification, `Error::VerificationFailed`, and destination read/stat permission requirements.

- Support folder transfers using OpenDAL operators, including local directories and S3, through the existing engine, progress and report APIs.
- Select conditional reads, revision checks and preserved metadata from operator capabilities; keep absolute filesystem paths in local reports.

## 0.1.2

- Release the current transfer implementation with OpenDAL 0.59.5 as the minimum supported version.
