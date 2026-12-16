# NestRS Storage

`nestrs-nest-storage` is a NestRS module for named object stores and for a
Nest-style local/S3 file service. Rust 1.90 or later is supported.

```toml
[dependencies]
nestrs-nest-storage = "0.1.2"
```

## Local file service

```rust
use nest_storage::{FileStorageService, StorageModule, StorageUploadInput};

// Register this module in the app imports and inject FileStorageService.
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let storage = FileStorageService::local("./uploads", "/static")?;
let module = StorageModule::for_file_service(storage.clone());

storage.upload("photos/example.txt", StorageUploadInput::buffer("hello")).await?;
let meta = storage.head("photos/example.txt").await?.unwrap();
assert_eq!(meta.content_length, 5);
assert_eq!(storage.get_public_url("photos/example.txt")?, "/static/photos/example.txt");
# Ok(())
# }
```

| Nest-style contract | Rust method |
| --- | --- |
| `isCloud()` | `is_cloud()` |
| `upload(key, input)` | `upload(key, StorageUploadInput::buffer(…))` or `StorageUploadInput::stream(…)` |
| `delete`, `exists`, `head` | `delete`, `exists`, `head` |
| `getStream` | `get_stream` returns a Tokio `AsyncRead` |
| `getPublicUrl`, `getSignedUrl` | `get_public_url`, `get_signed_url` |

Local storage has no native signed URL. Route private data through the app's
authorization check; don't expose its directory via a public static mount.
The local root should be writeable only by the app, not by untrusted local
users or other processes that can create symlinks. The storage layer does not
authenticate end users or decide which keys they can access.

## S3-compatible storage

Enable the `aws-sdk` feature and create `FileStorageService::s3(client,
bucket, public_base_url)` with a configured AWS SDK Rust `Client`. Configure
region, credentials, endpoint and path-style options through that client.
Use an SDK version compatible with the application's Rust toolchain. The
public URL base is explicit so a CDN or reverse proxy can differ from the
private API endpoint.

The S3 service preserves content type, cache control and optional canned ACL
on upload. If the bucket forbids object ACLs, leave `input.acl` unset rather
than asking the library to bypass that policy. Stream uploads spool to a
private temporary file for retryable, bounded-memory requests. Callers
should enforce request size limits and timeouts before accepting an upload.
S3 signed GET URLs default to 300 seconds and support response MIME type and
disposition/UTF-8 attachment filenames; these are included before signing.

Existing consumers can still use `StorageModule::for_root`, `Storage` and
`Disk` for the lower-level named-disk interface. No private application
template is required to use or test the crate.

```sh
cargo test --locked --all-targets
cargo test --locked --all-features --all-targets
# Opt in to the live test with a disposable S3-compatible server:
NESTRS_S3_ENDPOINT=http://127.0.0.1:5000 NESTRS_S3_ACCESS_KEY=local NESTRS_S3_SECRET_KEY=local \
  cargo test --locked --all-features live_s3_metadata_and_signed_download -- --ignored
```
