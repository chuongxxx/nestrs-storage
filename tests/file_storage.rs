use bytes::Bytes;
use nest_storage::{FileStorageService, StorageError, StorageSignedUrlOptions, StorageUploadInput};
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn local_provider_round_trips_file_contract_and_ignores_acl() {
    let temp = tempfile::tempdir().unwrap();
    let store = FileStorageService::local(temp.path().join("uploads"), "/static/").unwrap();
    let key = "nested/báo giá#.txt";
    assert!(!store.is_cloud());
    assert!(store.head(key).await.unwrap().is_none());
    assert!(!store.exists(key).await.unwrap());
    assert!(store.get_stream(key).await.is_err());
    let mut input = StorageUploadInput::buffer("hello");
    input.content_length = Some(5);
    input.content_type = Some("text/plain".into());
    input.acl = Some(nest_storage::StorageAcl::PublicRead);
    store.upload(key, input).await.unwrap();
    assert!(store.exists(key).await.unwrap());
    let info = store.head(key).await.unwrap().unwrap();
    assert_eq!(info.content_length, 5);
    assert_eq!(info.content_type, None);
    assert!(info.last_modified.is_some());
    let mut out = vec![];
    store
        .get_stream(key)
        .await
        .unwrap()
        .read_to_end(&mut out)
        .await
        .unwrap();
    assert_eq!(out, b"hello");
    assert_eq!(
        store.get_public_url(key).unwrap(),
        "/static/nested/b%C3%A1o%20gi%C3%A1%23.txt"
    );
    assert_eq!(
        store
            .get_signed_url(key, StorageSignedUrlOptions::default())
            .await
            .unwrap(),
        None
    );
    store.delete(key).await.unwrap();
    store.delete(key).await.unwrap();
    assert!(!store.exists(key).await.unwrap());
}

#[tokio::test]
async fn local_stream_keeps_zero_length_and_aborts_mismatched_replacements() {
    let temp = tempfile::tempdir().unwrap();
    let store = FileStorageService::local(temp.path(), "/static").unwrap();
    let make = |bytes| StorageUploadInput::stream(Box::pin(std::io::Cursor::new(bytes)));
    let key = "doc.bin";
    let initial = Bytes::from(vec![42_u8; 7 * 1024 * 1024]);
    let mut input = make(initial.clone());
    input.content_length = Some(initial.len() as u64);
    store.upload(key, input).await.unwrap();
    let mut wrong = make(Bytes::from_static(b"short"));
    wrong.content_length = Some(500);
    assert!(matches!(
        store.upload(key, wrong).await,
        Err(StorageError::Length)
    ));
    let mut actual = vec![];
    store
        .get_stream(key)
        .await
        .unwrap()
        .read_to_end(&mut actual)
        .await
        .unwrap();
    assert_eq!(actual, initial.as_ref());
    store.upload("empty", make(Bytes::new())).await.unwrap();
    assert_eq!(
        store.head("empty").await.unwrap().unwrap().content_length,
        0
    );
}

#[tokio::test]
async fn rejects_ambiguous_keys_for_reads_and_writes() {
    let temp = tempfile::tempdir().unwrap();
    let store = FileStorageService::local(temp.path(), "/static").unwrap();
    for key in ["", "/a", "a/", "a//b", "./a", "a/../b", "a\\b"] {
        assert!(
            matches!(
                store.upload(key, StorageUploadInput::buffer("data")).await,
                Err(StorageError::Path)
            ),
            "{key:?}"
        );
        assert!(
            matches!(store.head(key).await, Err(StorageError::Path)),
            "{key:?}"
        );
        assert!(
            matches!(store.get_public_url(key), Err(StorageError::Path)),
            "{key:?}"
        );
    }
}

#[cfg(feature = "aws-sdk")]
#[tokio::test]
#[ignore = "requires a disposable S3-compatible service"]
async fn live_s3_metadata_and_signed_download() {
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region, RequestChecksumCalculation};
    use nest_storage::StorageAcl;
    let endpoint = std::env::var("NESTRS_S3_ENDPOINT").unwrap();
    let cfg = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(&endpoint)
        .force_path_style(true)
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .credentials_provider(Credentials::new(
            std::env::var("NESTRS_S3_ACCESS_KEY").unwrap(),
            std::env::var("NESTRS_S3_SECRET_KEY").unwrap(),
            None,
            None,
            "test-env",
        ))
        .build();
    let client = aws_sdk_s3::Client::from_conf(cfg);
    let bucket = format!("nest-storage-{}", std::process::id());
    client.create_bucket().bucket(&bucket).send().await.unwrap();
    let store =
        FileStorageService::s3(client.clone(), &bucket, format!("{endpoint}/{bucket}")).unwrap();
    let key = "nested/sample.txt";
    assert!(store.is_cloud());
    assert!(store.head(key).await.unwrap().is_none());
    let mut input =
        StorageUploadInput::stream(Box::pin(std::io::Cursor::new(b"fixture S3 stream")));
    input.content_type = Some("text/plain".into());
    input.content_length = Some(17);
    input.cache_control = Some("private, max-age=0".into());
    input.acl = Some(StorageAcl::Private);
    store.upload(key, input).await.unwrap();
    let Some(info) = store.head(key).await.unwrap() else {
        panic!("S3 object missing after PUT")
    };
    assert_eq!(info.content_type.as_deref(), Some("text/plain"));
    assert_eq!(info.content_length, 17);
    assert!(info.etag.is_some() && info.last_modified.is_some());
    let meta = client
        .head_object()
        .bucket(&bucket)
        .key(key)
        .send()
        .await
        .unwrap();
    assert_eq!(meta.cache_control(), Some("private, max-age=0"));
    let mut body = vec![];
    store
        .get_stream(key)
        .await
        .unwrap()
        .read_to_end(&mut body)
        .await
        .unwrap();
    assert_eq!(body, b"fixture S3 stream");
    let signed = store
        .get_signed_url(
            key,
            StorageSignedUrlOptions {
                content_type: Some("application/octet-stream".into()),
                filename: Some("báo giá.txt".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    let parsed = reqwest::Url::parse(&signed).unwrap();
    let query: std::collections::BTreeMap<_, _> = parsed.query_pairs().collect();
    assert_eq!(query["X-Amz-Expires"], "300");
    assert_eq!(query["response-content-type"], "application/octet-stream");
    assert!(query["response-content-disposition"].contains("b%C3%A1o%20gi%C3%A1.txt"));
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let downloaded = http
        .get(parsed)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(downloaded.bytes().await.unwrap().as_ref(), body);
    store.delete(key).await.unwrap();
    store.delete(key).await.unwrap();
    assert!(!store.exists(key).await.unwrap());
    client.delete_bucket().bucket(&bucket).send().await.unwrap();
}
