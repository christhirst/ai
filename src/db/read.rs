use crate::db::{
    AppDb, HttpDbClient, TABLE_GDP, TABLE_HOMECIDES, decode_remote_records, escape_surreal_str,
    take_local_records,
};
use crate::prompt_typed::{GdpRecord, Homecides};
use surrealdb::{Connection, Surreal};

pub trait DbReadable {
    fn all_gdp_records(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<GdpRecord>, Box<dyn std::error::Error>>> + Send;
    fn gdp_records_by_year(
        &self,
        year: &str,
    ) -> impl std::future::Future<Output = Result<Vec<GdpRecord>, Box<dyn std::error::Error>>> + Send;
    fn all_homecides(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn homecides_by_city(
        &self,
        city: &str,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn homecides_by_citizenship(
        &self,
        citizenship: &str,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
    fn homecides_by_weapon(
        &self,
        weapon: &str,
    ) -> impl std::future::Future<Output = Result<Vec<Homecides>, Box<dyn std::error::Error>>> + Send;
}

async fn select_all_local<C, T>(
    db: &Surreal<C>,
    table: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>>
where
    C: Connection + Send + Sync,
    T: surrealdb_types::SurrealValue,
{
    match db.select(table).await {
        Ok(records) => Ok(records),
        Err(e) if e.to_string().contains("does not exist") => Ok(Vec::new()),
        Err(e) => Err(Box::new(e)),
    }
}

async fn query_local_records_by<C, T>(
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

async fn query_remote_records<T: serde::de::DeserializeOwned>(
    remote: &HttpDbClient,
    sql: &str,
    context: &str,
) -> Result<Vec<T>, Box<dyn std::error::Error>> {
    let res = remote.query_raw(sql).await?;
    decode_remote_records(res, context)
}

impl<C: Connection + Send + Sync> DbReadable for Surreal<C> {
    async fn all_gdp_records(&self) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        select_all_local(self, TABLE_GDP).await
    }

    async fn gdp_records_by_year(
        &self,
        year: &str,
    ) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        query_local_records_by(
            self,
            "SELECT * FROM gdp_record WHERE year = $year",
            "year",
            year,
            "gdp_records_by_year",
        )
        .await
    }

    async fn all_homecides(&self) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        select_all_local(self, TABLE_HOMECIDES).await
    }

    async fn homecides_by_city(
        &self,
        city: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        query_local_records_by(
            self,
            "SELECT * FROM homecides WHERE citiy = $city",
            "city",
            city,
            "homecides_by_city",
        )
        .await
    }

    async fn homecides_by_citizenship(
        &self,
        citizenship: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        query_local_records_by(
            self,
            "SELECT * FROM homecides WHERE Citizenship = $citizenship",
            "citizenship",
            citizenship,
            "homecides_by_citizenship",
        )
        .await
    }

    async fn homecides_by_weapon(
        &self,
        weapon: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        query_local_records_by(
            self,
            "SELECT * FROM homecides WHERE weapon = $weapon",
            "weapon",
            weapon,
            "homecides_by_weapon",
        )
        .await
    }
}

impl DbReadable for AppDb {
    async fn all_gdp_records(&self) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.all_gdp_records().await,
            AppDb::Remote(remote) => {
                query_remote_records(remote, "SELECT * FROM gdp_record", "all_gdp_records").await
            }
        }
    }

    async fn gdp_records_by_year(
        &self,
        year: &str,
    ) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.gdp_records_by_year(year).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(year);
                let sql = format!("SELECT * FROM gdp_record WHERE year = '{escaped}'");
                query_remote_records(remote, &sql, "gdp_records_by_year").await
            }
        }
    }

    async fn all_homecides(&self) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.all_homecides().await,
            AppDb::Remote(remote) => {
                query_remote_records(remote, "SELECT * FROM homecides", "all_homecides").await
            }
        }
    }

    async fn homecides_by_city(
        &self,
        city: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.homecides_by_city(city).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(city);
                let sql = format!("SELECT * FROM homecides WHERE citiy = '{escaped}'");
                query_remote_records(remote, &sql, "homecides_by_city").await
            }
        }
    }

    async fn homecides_by_citizenship(
        &self,
        citizenship: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.homecides_by_citizenship(citizenship).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(citizenship);
                let sql = format!("SELECT * FROM homecides WHERE Citizenship = '{escaped}'");
                query_remote_records(remote, &sql, "homecides_by_citizenship").await
            }
        }
    }

    async fn homecides_by_weapon(
        &self,
        weapon: &str,
    ) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.homecides_by_weapon(weapon).await,
            AppDb::Remote(remote) => {
                let escaped = escape_surreal_str(weapon);
                let sql = format!("SELECT * FROM homecides WHERE weapon = '{escaped}'");
                query_remote_records(remote, &sql, "homecides_by_weapon").await
            }
        }
    }
}

/// Retrieves all `GdpRecord` entries from the database.
pub async fn get_all_gdp_records<T: DbReadable>(
    db: &T,
) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
    db.all_gdp_records().await
}

/// Retrieves all `GdpRecord` entries matching a specific calendar year.
pub async fn get_gdp_records_by_year<T: DbReadable>(
    db: &T,
    year: &str,
) -> Result<Vec<GdpRecord>, Box<dyn std::error::Error>> {
    db.gdp_records_by_year(year).await
}

/// Retrieves all `Homecides` entries from the database.
pub async fn get_all_homecides<T: DbReadable>(
    db: &T,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.all_homecides().await
}

/// Retrieves all `Homecides` entries matching a specific city.
pub async fn get_homecides_by_city<T: DbReadable>(
    db: &T,
    city: &str,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.homecides_by_city(city).await
}

/// Retrieves all `Homecides` entries matching a specific citizenship.
pub async fn get_homecides_by_citizenship<T: DbReadable>(
    db: &T,
    citizenship: &str,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.homecides_by_citizenship(citizenship).await
}

/// Retrieves all `Homecides` entries matching a specific weapon.
pub async fn get_homecides_by_weapon<T: DbReadable>(
    db: &T,
    weapon: &str,
) -> Result<Vec<Homecides>, Box<dyn std::error::Error>> {
    db.homecides_by_weapon(weapon).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DatabaseConfig;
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
    async fn test_remote_read_handles_null_as_empty_and_propagates_decode_error() {
        let (addr, server) = spawn_sequence_http_server(2, |idx, _req| match idx {
            0 => (200, r#"[{"status":"OK","result":null}]"#.to_string()),
            1 => (
                200,
                r#"[{"status":"OK","result":[{"unexpected":"shape"}]}]"#.to_string(),
            ),
            _ => unreachable!(),
        })
        .await;

        let db = remote_db(addr);
        let empty = get_gdp_records_by_year(&db, "2025").await.unwrap();
        assert!(empty.is_empty());

        let err = get_all_gdp_records(&db).await.unwrap_err();
        assert!(err.to_string().contains("missing field"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_local_read_before_table_exists_and_decode_error_propagation() {
        let db = init_memory_db("read_test_ns", "read_test_db")
            .await
            .unwrap();

        let empty = get_gdp_records_by_year(&db, "2025").await.unwrap();
        assert!(empty.is_empty());

        // Insert a record missing the required `gdp` float field to simulate schema drift
        db.query("INSERT INTO gdp_record { year: '2025', wrong_field: 'oops' };")
            .await
            .unwrap();
        let err = get_gdp_records_by_year(&db, "2025").await.unwrap_err();
        assert!(!err.to_string().is_empty());
    }
}
