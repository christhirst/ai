use crate::db::{
    AppDb, HttpDbClient, TABLE_GDP, TABLE_HOMECIDES, decode_remote_records, escape_surreal_str,
    take_local_records,
};
use crate::prompt_typed::{GdpRecord, Homecides};
use surrealdb::{Connection, Surreal};

pub trait DbDeletable {
    fn delete_all_gdps(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<GdpRecord>, Box<dyn std::error::Error>>> + Send;
    fn delete_gdps_by_year(
        &self,
        year: &str,
    ) -> impl std::future::Future<Output = Result<Vec<GdpRecord>, Box<dyn std::error::Error>>> + Send;
    fn delete_all_homecides(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn delete_homecides_by_city(
        &self,
        city: &str,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn delete_homecides_by_citizenship(
        &self,
        citizenship: &str,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
}

async fn delete_all_local<C, T>(
    db: &Surreal<C>,
    table: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>>
where
    C: Connection + Send + Sync,
    T: surrealdb_types::SurrealValue,
{
    match db.delete(table).await {
        Ok(records) => Ok(records),
        Err(e) if e.to_string().contains("does not exist") => Ok(Vec::new()),
        Err(e) => Err(Box::new(e)),
    }
}

async fn delete_local_by<C, T>(
    db: &Surreal<C>,
    sql: &str,
    bind_key: &'static str,
    bind_val: &str,
    context: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>>
where
    C: Connection + Send + Sync,
    T: surrealdb_types::SurrealValue,
{
    let mut response = db.query(sql).bind((bind_key, bind_val.to_string())).await?;
    take_local_records(&mut response, context)
}

async fn delete_remote_records<T: serde::de::DeserializeOwned>(
    remote: &HttpDbClient,
    sql: &str,
    context: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>> {
    let res = remote.query_raw(sql).await?;
    decode_remote_records(res, context)
}

impl<C: Connection + Send + Sync> DbDeletable for Surreal<C> {
    async fn delete_all_gdps(&self) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        delete_all_local(self, TABLE_GDP).await
    }

    async fn delete_gdps_by_year(
        &self,
        year: &str,
    ) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        delete_local_by(
            self,
            "DELETE FROM gdp_record WHERE year = $year RETURN BEFORE",
            "year",
            year,
            "delete_gdps_by_year",
        )
        .await
    }

    async fn delete_all_homecides(&self) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        delete_all_local(self, TABLE_HOMECIDES).await
    }

    async fn delete_homecides_by_city(
        &self,
        city: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        delete_local_by(
            self,
            "DELETE FROM homecides WHERE citiy = $city RETURN BEFORE",
            "city",
            city,
            "delete_homecides_by_city",
        )
        .await
    }

    async fn delete_homecides_by_citizenship(
        &self,
        citizenship: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        delete_local_by(
            self,
            "DELETE FROM homecides WHERE Citizenship = $citizenship RETURN BEFORE",
            "citizenship",
            citizenship,
            "delete_homecides_by_citizenship",
        )
        .await
    }
}

impl DbDeletable for AppDb {
    async fn delete_all_gdps(&self) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.delete_all_gdps().await,
            AppDb::Remote(remote) => {
                delete_remote_records(
                    remote,
                    "DELETE FROM gdp_record RETURN BEFORE",
                    "delete_all_gdps",
                )
                .await
            }
        }
    }

    async fn delete_gdps_by_year(
        &self,
        year: &str,
    ) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.delete_gdps_by_year(year).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(year);
                let sql = format!("DELETE FROM gdp_record WHERE year = '{escaped}' RETURN BEFORE");
                delete_remote_records(remote, &sql, "delete_gdps_by_year").await
            }
        }
    }

    async fn delete_all_homecides(&self) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.delete_all_homecides().await,
            AppDb::Remote(remote) => {
                delete_remote_records(
                    remote,
                    "DELETE FROM homecides RETURN BEFORE",
                    "delete_all_homecides",
                )
                .await
            }
        }
    }

    async fn delete_homecides_by_city(
        &self,
        city: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.delete_homecides_by_city(city).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(city);
                let sql = format!("DELETE FROM homecides WHERE citiy = '{escaped}' RETURN BEFORE");
                delete_remote_records(remote, &sql, "delete_homecides_by_city").await
            }
        }
    }

    async fn delete_homecides_by_citizenship(
        &self,
        citizenship: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.delete_homecides_by_citizenship(citizenship).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(citizenship);
                let sql =
                    format!("DELETE FROM homecides WHERE Citizenship = '{escaped}' RETURN BEFORE");
                delete_remote_records(remote, &sql, "delete_homecides_by_citizenship").await
            }
        }
    }
}

/// Deletes all `GdpRecord` entries from the database.
pub async fn delete_all_gdp_records<T: DbDeletable>(
    db: &T,
) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
    db.delete_all_gdps().await
}

/// Deletes `GdpRecord` entries matching a specific calendar year, returning the deleted records.
pub async fn delete_gdp_records_by_year<T: DbDeletable>(
    db: &T,
    year: &str,
) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
    db.delete_gdps_by_year(year).await
}

/// Deletes all `Homecides` entries from the database.
pub async fn delete_all_homecides<T: DbDeletable>(
    db: &T,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.delete_all_homecides().await
}

/// Deletes `Homecides` entries matching a specific city, returning the deleted records.
pub async fn delete_homecides_by_city<T: DbDeletable>(
    db: &T,
    city: &str,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.delete_homecides_by_city(city).await
}

/// Deletes `Homecides` entries matching a specific citizenship, returning the deleted records.
pub async fn delete_homecides_by_citizenship<T: DbDeletable>(
    db: &T,
    citizenship: &str,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.delete_homecides_by_citizenship(citizenship).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DatabaseConfig;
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
    async fn test_remote_delete_gdps_by_year_includes_return_before_and_propagates_errors() {
        let (addr, server) = spawn_sequence_http_server(3, |idx, _req| match idx {
            0 => (
                200,
                r#"[{"status":"OK","result":[{"year":"2020","gdp":3.8}]}]"#.to_string(),
            ),
            1 => (200, r#"[{"status":"OK","result":null}]"#.to_string()),
            2 => (
                200,
                r#"[{"status":"OK","result":[{"invalid":true}]}]"#.to_string(),
            ),
            _ => unreachable!(),
        })
        .await;

        let db = remote_db(addr);
        let deleted = delete_gdp_records_by_year(&db, "2020").await.unwrap();
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].year, "2020");

        let empty = delete_gdp_records_by_year(&db, "2021").await.unwrap();
        assert!(empty.is_empty());

        let decode_err = delete_all_gdp_records(&db).await.unwrap_err();
        assert!(decode_err.to_string().contains("missing field"));

        let reqs = server.await.unwrap();
        assert!(reqs[0].contains("DELETE FROM gdp_record WHERE year = '2020' RETURN BEFORE"));
    }
}
