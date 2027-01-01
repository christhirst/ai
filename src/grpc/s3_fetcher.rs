use crate::config::S3StorageConfig;
use crate::grpc::file_attachment::DocumentAttachment;
use base64::Engine;
use s3::bucket::Bucket;
use s3::creds::Credentials;
use s3::region::Region;

/// Parses a full S3 URI ("s3://bucket/key/path.ext") or a bare key ("key/path.ext").
/// Returns `(bucket_name, object_key)`.
pub fn parse_s3_uri(
    raw: &str,
    default_bucket: Option<&str>,
) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
    let trimmed = raw.trim();
    if let Some(stripped) = trimmed.strip_prefix("s3://") {
        let mut parts = stripped.splitn(2, '/');
        let bucket = parts.next().unwrap_or("").trim();
        let key = parts.next().unwrap_or("").trim_start_matches('/');
        if bucket.is_empty() || key.is_empty() {
            return Err(format!(
                "Invalid S3 URI '{trimmed}': expected format 's3://<bucket>/<key>'"
            )
            .into());
        }
        Ok((bucket.to_string(), key.to_string()))
    } else if let Some(bucket) = default_bucket.filter(|b| !b.trim().is_empty()) {
        let key = trimmed.trim_start_matches('/');
        if key.is_empty() {
            return Err("Invalid S3 object key: empty key provided".into());
        }
        Ok((bucket.trim().to_string(), key.to_string()))
    } else {
        Err(format!(
            "Cannot resolve S3 bucket for '{trimmed}': provide a full S3 URI ('s3://bucket/key') or configure a default bucket."
        )
        .into())
    }
}

/// Downloads document(s) from S3 concurrently (bounded to 4 in flight) and prepares them as
/// `DocumentAttachment` instances in the exact input order.
pub async fn fetch_s3_documents(
    config: &S3StorageConfig,
    default_bucket: Option<&str>,
    uris_or_keys: &[String],
) -> Result<Vec<DocumentAttachment>, Box<dyn std::error::Error + Send + Sync>> {
    if uris_or_keys.is_empty() {
        return Ok(Vec::new());
    }

    let fallback_bucket = default_bucket
        .or(config.bucket.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let region = if let Some(ref endpoint) = config.endpoint {
        let ep = endpoint.trim().trim_end_matches('/').to_string();
        Region::Custom {
            region: config
                .region
                .clone()
                .unwrap_or_else(|| "us-east-1".to_string()),
            endpoint: ep,
        }
    } else if let Some(ref r) = config.region {
        r.parse().unwrap_or(Region::UsEast1)
    } else {
        Region::UsEast1
    };

    let credentials = Credentials::new(
        config.access_key.as_deref(),
        config.secret_key.as_deref(),
        config.session_token.as_deref(),
        None,
        None,
    )?;

    // Default path_style to true for custom endpoints (MinIO/Ceph/corporate S3) unless specified otherwise
    let path_style = config
        .path_style
        .unwrap_or_else(|| config.endpoint.is_some());

    let mut targets = Vec::with_capacity(uris_or_keys.len());
    for (idx, uri_or_key) in uris_or_keys.iter().enumerate() {
        let (bucket_name, key) = parse_s3_uri(uri_or_key, fallback_bucket)?;
        targets.push((idx, bucket_name, key));
    }

    let total = targets.len();
    let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(4));
    let mut join_set = tokio::task::JoinSet::new();

    for (idx, bucket_name, key) in targets {
        let region = region.clone();
        let credentials = credentials.clone();
        let semaphore = std::sync::Arc::clone(&semaphore);

        join_set.spawn(async move {
            let _permit = semaphore.acquire_owned().await.map_err(
                |e| -> Box<dyn std::error::Error + Send + Sync> {
                    format!("S3 download semaphore closed: {e}").into()
                },
            )?;

            let mut bucket = Bucket::new(&bucket_name, region, credentials)?;
            if path_style {
                bucket.set_path_style();
            }

            tracing::info!(
                bucket = %bucket_name,
                key = %key,
                "PopulateTable S3: downloading document from S3"
            );

            let response = bucket
                .get_object(&key)
                .await
                .map_err(|e| format!("Failed to download 's3://{bucket_name}/{key}': {e}"))?;

            if response.status_code() != 200 {
                return Err(format!(
                    "Failed to download 's3://{bucket_name}/{key}': HTTP status {}",
                    response.status_code()
                )
                .into());
            }

            let bytes = response.bytes().to_vec();
            let full_uri = format!("s3://{bucket_name}/{key}");
            let is_pdf = bytes.starts_with(b"%PDF-") || key.to_lowercase().ends_with(".pdf");

            let attachment = if is_pdf {
                let base64_data = base64::engine::general_purpose::STANDARD.encode(&bytes);
                DocumentAttachment::Pdf {
                    base64_data,
                    filename: Some(full_uri),
                }
            } else {
                let content = match String::from_utf8(bytes) {
                    Ok(s) => s,
                    Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
                };

                if content.trim().is_empty() {
                    return Err(format!(
                        "Document '{full_uri}' contains no readable text content."
                    )
                    .into());
                }

                DocumentAttachment::Text {
                    content,
                    filename: Some(full_uri),
                }
            };

            Ok::<(usize, DocumentAttachment), Box<dyn std::error::Error + Send + Sync>>((
                idx, attachment,
            ))
        });
    }

    let mut ordered: Vec<Option<DocumentAttachment>> = vec![None; total];
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok(Ok((idx, attachment))) => ordered[idx] = Some(attachment),
            Ok(Err(err)) => {
                join_set.abort_all();
                return Err(err);
            }
            Err(err) => {
                join_set.abort_all();
                return Err(format!("S3 download task failed: {err}").into());
            }
        }
    }

    Ok(ordered.into_iter().flatten().collect())
}
