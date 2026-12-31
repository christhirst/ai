use crate::db::{
    AppDb, TABLE_GDP, TABLE_HOMECIDES, decode_remote_records, escape_surreal_str,
    format_surreal_ident,
};
use crate::prompt_typed::{GdpRecord, Homecides};
use std::sync::LazyLock;
use surrealdb::{Connection, Surreal};

static ISO_DATETIME_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r#""(\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?)?)""#,
    )
    .expect("Valid datetime regex")
});

pub trait DbWritable {
    fn create_homecide(
        &self,
        record: &Homecides,
    ) -> impl std::future::Future<Output = Result<Option<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn create_homecides(
        &self,
        records: &[Homecides],
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn create_gdp(
        &self,
        record: &GdpRecord,
    ) -> impl std::future::Future<Output = Result<Option<GdpRecord>, Box<dyn std::error::Error>>> + Send;
    fn create_gdps(
        &self,
        records: &[GdpRecord],
    ) -> impl std::future::Future<Output = Result<Vec<GdpRecord>, Box<dyn std::error::Error>>> + Send;
    fn create_dynamic_records(
        &self,
        table: &str,
        records: &[serde_json::Value],
    ) -> impl std::future::Future<
        Output = Result<Vec<serde_json::Value>, Box<dyn std::error::Error>>,
    > + Send;
}

fn ensure_finite_gdp(gdp: f64) -> Result<(), Box<dyn std::error::Error>> {
    if !gdp.is_finite() {
        return Err(format!("Invalid non-finite GDP value: {gdp}").into());
    }
    Ok(())
}

fn format_homecide_ql(record: &Homecides) -> String {
    let date_str = record.Date.to_string();
    let prison_str = record.Prison_time.to_string();
    let citiy_escaped = escape_surreal_str(&record.citiy);
    let citizenship_escaped = escape_surreal_str(&record.Citizenship);
    let weapon_escaped = escape_surreal_str(&record.weapon);
    let other_escaped = escape_surreal_str(&record.Other_sentence);
    format!(
        "{{ citiy: '{citiy_escaped}', Citizenship: '{citizenship_escaped}', Date: <datetime>'{date_str}', weapon: '{weapon_escaped}', Prison_time: <duration>'{prison_str}', Other_sentence: '{other_escaped}' }}"
    )
}

fn format_gdp_ql(record: &GdpRecord) -> Result<String, Box<dyn std::error::Error>> {
    ensure_finite_gdp(record.gdp)?;
    let year_escaped = escape_surreal_str(&record.year);
    Ok(format!("{{ year: '{year_escaped}', gdp: {} }}", record.gdp))
}

impl<C: Connection + Send + Sync> DbWritable for Surreal<C> {
    async fn create_homecide(
        &self,
        record: &Homecides,
    ) -> Result<Option<Homecides>, Box<dyn std::error::Error>> {
        let res = self.create(TABLE_HOMECIDES).content(record.clone()).await?;
        Ok(res)
    }

    async fn create_homecides(
        &self,
        records: &[Homecides],
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let res = self
            .insert(TABLE_HOMECIDES)
            .content(records.to_vec())
            .await?;
        Ok(res)
    }

    async fn create_gdp(
        &self,
        record: &GdpRecord,
    ) -> Result<Option<GdpRecord>, Box<dyn std::error::Error>> {
        ensure_finite_gdp(record.gdp)?;
        let res = self.create(TABLE_GDP).content(record.clone()).await?;
        Ok(res)
    }

    async fn create_gdps(
        &self,
        records: &[GdpRecord],
    ) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        for r in records {
            ensure_finite_gdp(r.gdp)?;
        }
        let res = self.insert(TABLE_GDP).content(records.to_vec()).await?;
        Ok(res)
    }

    async fn create_dynamic_records(
        &self,
        table: &str,
        records: &[serde_json::Value],
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
        let _ = format_surreal_ident(table)?;
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let cleaned: Vec<serde_json::Value> = records.iter().map(strip_null_fields).collect();
        let res: Vec<serde_json::Value> = self.insert(table).content(cleaned).await?;
        Ok(res)
    }
}

impl DbWritable for AppDb {
    async fn create_homecide(
        &self,
        record: &Homecides,
    ) -> Result<Option<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.create_homecide(record).await,
            AppDb::Remote(remote) => {
                let row_ql = format_homecide_ql(record);
                let sql = format!("INSERT INTO homecides {row_ql};");
                let res = remote.query_raw(&sql).await?;
                let items: Vec<Homecides> = decode_remote_records(res, "create_homecide")?;
                Ok(items.into_iter().next())
            }
        }
    }

    async fn create_homecides(
        &self,
        records: &[Homecides],
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.create_homecides(records).await,
            AppDb::Remote(remote) => {
                if records.is_empty() {
                    return Ok(Vec::new());
                }
                let values_ql: Vec<String> = records.iter().map(format_homecide_ql).collect();
                let sql = format!("INSERT INTO homecides [{}];", values_ql.join(", "));
                let res = remote.query_raw(&sql).await?;
                decode_remote_records(res, "create_homecides")
            }
        }
    }

    async fn create_gdp(
        &self,
        record: &GdpRecord,
    ) -> Result<Option<GdpRecord>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.create_gdp(record).await,
            AppDb::Remote(remote) => {
                let row_ql = format_gdp_ql(record)?;
                let sql = format!("INSERT INTO gdp_record {row_ql};");
                let res = remote.query_raw(&sql).await?;
                let items: Vec<GdpRecord> = decode_remote_records(res, "create_gdp")?;
                Ok(items.into_iter().next())
            }
        }
    }

    async fn create_gdps(
        &self,
        records: &[GdpRecord],
    ) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.create_gdps(records).await,
            AppDb::Remote(remote) => {
                if records.is_empty() {
                    return Ok(Vec::new());
                }
                let mut values_ql = Vec::with_capacity(records.len());
                for r in records {
                    values_ql.push(format_gdp_ql(r)?);
                }
                let sql = format!("INSERT INTO gdp_record [{}];", values_ql.join(", "));
                let res = remote.query_raw(&sql).await?;
                decode_remote_records(res, "create_gdps")
            }
        }
    }

    async fn create_dynamic_records(
        &self,
        table: &str,
        records: &[serde_json::Value],
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.create_dynamic_records(table, records).await,
            AppDb::Remote(remote) => {
                let safe_table = format_surreal_ident(table)?;
                if records.is_empty() {
                    return Ok(Vec::new());
                }
                let cleaned: Vec<serde_json::Value> =
                    records.iter().map(strip_null_fields).collect();
                let data_json = serde_json::to_string(&cleaned)?;
                let coerced_json = coerce_surrealql_literals(&data_json);
                let sql = format!("INSERT INTO {safe_table} {coerced_json};");
                let res = remote.query_raw(&sql).await?;
                decode_remote_records(res, "create_dynamic_records")
            }
        }
    }
}

/// Coerces ISO-8601 datetime strings into SurrealQL `<datetime>'...'` literals
/// so SCHEMAFULL `TYPE datetime` fields are properly coerced instead of rejected as string.
pub fn coerce_surrealql_literals(json_str: &str) -> String {
    ISO_DATETIME_RE
        .replace_all(json_str, "<datetime>'$1'")
        .to_string()
}

/// Recursively removes null values from JSON objects so SurrealDB treats them as NONE (absent)
/// instead of literal NULL, preventing coercion errors on `none | record<...>` schema fields.
pub fn strip_null_fields(val: &serde_json::Value) -> serde_json::Value {
    match val {
        serde_json::Value::Object(map) => {
            let filtered: serde_json::Map<String, serde_json::Value> = map
                .iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k.clone(), strip_null_fields(v)))
                .collect();
            serde_json::Value::Object(filtered)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(strip_null_fields).collect())
        }
        other => other.clone(),
    }
}

/// Creates a single `GdpRecord` in the database.
pub async fn create_gdp_record<T: DbWritable>(
    db: &T,
    record: &GdpRecord,
) -> Result<Option<GdpRecord>, Box<dyn std::error::Error>> {
    db.create_gdp(record).await
}

/// Creates multiple `GdpRecord` entries in bulk in the database.
pub async fn create_gdp_records<T: DbWritable>(
    db: &T,
    records: &[GdpRecord],
) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
    db.create_gdps(records).await
}

/// Creates a single `Homecides` record in the database.
pub async fn create_homecide_record<T: DbWritable>(
    db: &T,
    record: &Homecides,
) -> Result<Option<Homecides>, Box<dyn std::error::Error>> {
    db.create_homecide(record).await
}

/// Creates multiple `Homecides` entries in bulk in the database.
pub async fn create_homecide_records<T: DbWritable>(
    db: &T,
    records: &[Homecides],
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.create_homecides(records).await
}

/// Inserts dynamic/generic JSON records in bulk into the specified database table.
pub async fn insert_dynamic_records<T: DbWritable>(
    db: &T,
    table: &str,
    records: &[serde_json::Value],
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    db.create_dynamic_records(table, records).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DatabaseConfig;
    use crate::db::HttpDbClient;
    use crate::db::init_memory_db;
    use crate::db::test_support::spawn_sequence_http_server;

    fn remote_db(addr: std::net::SocketAddr) -> AppDb {
        AppDb::Remote(HttpDbClient::new(&DatabaseConfig {
            endpoint: format!("http://{addr}"),
            namespace: "data".to_string(),
            database: "ai".to_string(),
            username: None,
            password: None,
            auth_level: None,
        }))
    }

    #[tokio::test]
    async fn test_create_gdps_empty_remote_skips_http_call() {
        let db = AppDb::Remote(HttpDbClient::new(&DatabaseConfig {
            endpoint: "http://127.0.0.1:1".to_string(),
            namespace: "data".to_string(),
            database: "ai".to_string(),
            username: None,
            password: None,
            auth_level: None,
        }));
        let res = create_gdp_records(&db, &[]).await.unwrap();
        assert!(res.is_empty());
    }

    #[tokio::test]
    async fn test_create_gdp_rejects_non_finite_values() {
        let local_db = AppDb::Local(init_memory_db("gdp_nan_ns", "gdp_nan_db").await.unwrap());
        let remote = AppDb::Remote(HttpDbClient::new(&DatabaseConfig {
            endpoint: "http://127.0.0.1:1".to_string(),
            namespace: "data".to_string(),
            database: "ai".to_string(),
            username: None,
            password: None,
            auth_level: None,
        }));

        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let rec = GdpRecord {
                year: "2025".to_string(),
                gdp: bad,
            };
            assert!(create_gdp_record(&local_db, &rec).await.is_err());
            assert!(create_gdp_record(&remote, &rec).await.is_err());
            assert!(
                create_gdp_records(&remote, std::slice::from_ref(&rec))
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn test_create_dynamic_records_quotes_hyphenated_table_and_handles_null_or_decode_error()
    {
        let (addr, server) = spawn_sequence_http_server(2, |idx, _req| match idx {
            0 => (200, r#"[{"status":"OK","result":null}]"#.to_string()),
            1 => (
                200,
                r#"[{"status":"OK","result":"not-an-array"}]"#.to_string(),
            ),
            _ => unreachable!(),
        })
        .await;

        let db = remote_db(addr);
        let invalid_err =
            insert_dynamic_records(&db, "bad; DROP TABLE x", &[serde_json::json!({"a": 1})])
                .await
                .unwrap_err();
        assert!(
            invalid_err
                .to_string()
                .contains("Invalid SurrealQL identifier")
        );

        let empty = insert_dynamic_records(&db, "my-table", &[serde_json::json!({"a": 1})])
            .await
            .unwrap();
        assert!(empty.is_empty());

        let decode_err = insert_dynamic_records(&db, "my-table", &[serde_json::json!({"a": 1})])
            .await
            .unwrap_err();
        assert!(!decode_err.to_string().is_empty());

        let reqs = server.await.unwrap();
        assert!(reqs[0].contains("INSERT INTO `my-table`"));
    }
}
