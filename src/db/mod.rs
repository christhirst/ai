pub mod autonomous_research;
pub mod delete;
pub mod init;
pub mod read;
pub mod research_ledger;
pub mod schema;
pub mod skills;
pub mod write;

pub use autonomous_research::*;
pub use delete::*;
pub use init::*;
pub use read::*;
pub use research_ledger::*;
pub use schema::*;
pub use skills::*;
use surrealdb_types::SurrealValue;
pub use write::*;

pub const TABLE_GDP: &str = "gdp_record";
pub const TABLE_HOMECIDES: &str = "homecides";

/// Escapes backslashes and single quotes for safe interpolation into single-quoted SurrealQL literals.
pub fn escape_surreal_str(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

fn is_bare_surreal_ident(ident: &str) -> bool {
    let mut chars = ident.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Validates a SurrealQL identifier (table, namespace, or database name) and formats it safely.
///
/// Bare ASCII identifiers (`[A-Za-z_][A-Za-z0-9_]*`) are returned unquoted, while valid
/// identifiers containing hyphens or leading digits (`[A-Za-z0-9_-]+` with at least one
/// alphanumeric character) are backtick-quoted. Any other characters are rejected.
pub fn format_surreal_ident(ident: &str) -> Result<String, String> {
    if is_bare_surreal_ident(ident) {
        return Ok(ident.to_string());
    }
    if !ident.is_empty()
        && ident
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        && ident.chars().any(|c| c.is_ascii_alphanumeric())
    {
        return Ok(format!("`{ident}`"));
    }
    Err(format!(
        "Invalid SurrealQL identifier '{ident}': only ASCII alphanumeric characters, underscores, and hyphens are allowed"
    ))
}

pub(crate) fn quote_raw_surreal_ident(ident: &str) -> String {
    format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`"))
}

/// Decodes a JSON value returned by `HttpDbClient::query_raw` into `Vec<T>`,
/// explicitly treating `Value::Null` as an empty list and propagating decode errors.
pub(crate) fn decode_remote_records<T: serde::de::DeserializeOwned>(
    res: serde_json::Value,
    context: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>> {
    match res {
        serde_json::Value::Null => Ok(Vec::new()),
        other => serde_json::from_value::<Vec<T>>(other).map_err(|e| {
            tracing::warn!(
                context = %context,
                error = %e,
                "Failed to decode remote SurrealDB records"
            );
            Box::new(e) as Box<dyn std::error::Error>
        }),
    }
}

/// Extracts `Vec<T>` from statement 0 of a local SurrealDB query response, treating
/// non-existent tables and `None`/`Null` results as empty while propagating decode errors.
pub(crate) fn take_local_records<T: surrealdb_types::SurrealValue>(
    response: &mut surrealdb::IndexedResults,
    context: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>> {
    let val = match response.take::<surrealdb_types::Value>(0) {
        Ok(v) => v,
        Err(e) if e.to_string().contains("does not exist") => return Ok(Vec::new()),
        Err(e) => {
            tracing::warn!(
                context = %context,
                error = %e,
                "Local SurrealDB query returned an error"
            );
            return Err(Box::new(e));
        }
    };

    match val {
        surrealdb_types::Value::None | surrealdb_types::Value::Null => Ok(Vec::new()),
        surrealdb_types::Value::Array(_) => Vec::<T>::from_value(val).map_err(|e| {
            tracing::warn!(
                context = %context,
                error = %e,
                "Failed to decode local SurrealDB record array"
            );
            Box::new(e) as Box<dyn std::error::Error>
        }),
        other => T::from_value(other).map(|item| vec![item]).map_err(|e| {
            tracing::warn!(
                context = %context,
                error = %e,
                "Failed to decode local SurrealDB record"
            );
            Box::new(e) as Box<dyn std::error::Error>
        }),
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    pub(crate) async fn read_http_request(stream: &mut TcpStream) -> String {
        let mut buf = Vec::with_capacity(4096);
        let mut tmp = [0u8; 2048];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.unwrap();
            assert!(n > 0, "Unexpected EOF before HTTP headers completed");
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        let headers_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let content_length = headers_str
            .lines()
            .find_map(|line| {
                let (name, val) = line.split_once(':')?;
                if name.trim().eq_ignore_ascii_case("content-length") {
                    val.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);

        while buf.len() < header_end + content_length {
            let n = stream.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }

        String::from_utf8_lossy(&buf).to_string()
    }

    pub(crate) async fn spawn_sequence_http_server<F>(
        expected_requests: usize,
        mut handler: F,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Vec<String>>)
    where
        F: FnMut(usize, &str) -> (u16, String) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut captured = Vec::with_capacity(expected_requests);
            for idx in 0..expected_requests {
                let (mut stream, _) = listener.accept().await.unwrap();
                let req = read_http_request(&mut stream).await;
                let (status, body) = handler(idx, &req);
                captured.push(req);
                let reason = match status {
                    200 => "OK",
                    401 => "Unauthorized",
                    403 => "Forbidden",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
            captured
        });
        (addr, handle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompt_typed::GdpRecord;

    #[test]
    fn test_format_surreal_ident_valid_and_invalid() {
        assert_eq!(
            format_surreal_ident("incident_source").unwrap(),
            "incident_source"
        );
        assert_eq!(format_surreal_ident("_private_1").unwrap(), "_private_1");
        assert_eq!(format_surreal_ident("my-table").unwrap(), "`my-table`");
        assert_eq!(
            format_surreal_ident("2025_records").unwrap(),
            "`2025_records`"
        );

        assert!(format_surreal_ident("").is_err());
        assert!(format_surreal_ident("-").is_err());
        assert!(format_surreal_ident("foo bar").is_err());
        assert!(format_surreal_ident("foo; DROP TABLE x").is_err());
        assert!(format_surreal_ident("foo`bar").is_err());
        assert!(format_surreal_ident("foo'bar").is_err());
    }

    #[test]
    fn test_decode_remote_records_null_and_error() {
        let empty: Vec<GdpRecord> =
            decode_remote_records(serde_json::Value::Null, "test_null").unwrap();
        assert!(empty.is_empty());

        let valid = serde_json::json!([{"year": "2025", "gdp": 4.2}]);
        let decoded: Vec<GdpRecord> = decode_remote_records(valid, "test_valid").unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].year, "2025");

        let invalid = serde_json::json!([{"year": 123, "missing": true}]);
        let err = decode_remote_records::<GdpRecord>(invalid, "test_invalid").unwrap_err();
        assert!(err.to_string().contains("missing field") || err.to_string().contains("invalid"));
    }
}
