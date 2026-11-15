use crate::db::{AppDb, escape_surreal_str};
use surrealdb::{Connection, Surreal};

pub trait SchemaIntrospectable {
    fn db_info(
        &self,
    ) -> impl std::future::Future<Output = Result<serde_json::Value, Box<dyn std::error::Error>>> + Send;
    fn table_info(
        &self,
        table: &str,
    ) -> impl std::future::Future<Output = Result<serde_json::Value, Box<dyn std::error::Error>>> + Send;
    fn defined_tables(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<String>, Box<dyn std::error::Error>>> + Send;
    fn execute_query(
        &self,
        sql: &str,
    ) -> impl std::future::Future<Output = Result<serde_json::Value, Box<dyn std::error::Error>>> + Send;
}

impl<C: Connection + Send + Sync> SchemaIntrospectable for Surreal<C> {
    async fn db_info(&self) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let mut response = self.query("INFO FOR DB").await?;
        let info: Option<serde_json::Value> = response.take(0)?;
        Ok(info.unwrap_or(serde_json::Value::Null))
    }

    async fn table_info(
        &self,
        table: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let mut response = self.query(format!("INFO FOR TABLE {table}")).await?;
        let info: Option<serde_json::Value> = response.take(0)?;
        Ok(info.unwrap_or(serde_json::Value::Null))
    }

    async fn defined_tables(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let info = self.db_info().await?;
        if let Some(tables_obj) = info.get("tables").and_then(|t| t.as_object()) {
            Ok(tables_obj.keys().cloned().collect())
        } else {
            Ok(Vec::new())
        }
    }

    async fn execute_query(
        &self,
        sql: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let mut response = self.query(sql).await?;
        if let Ok(vec) = response.take::<Vec<serde_json::Value>>(0) {
            Ok(serde_json::Value::Array(vec))
        } else if let Ok(val) = response.take::<Option<serde_json::Value>>(0) {
            Ok(val.unwrap_or(serde_json::Value::Null))
        } else {
            Ok(serde_json::Value::Null)
        }
    }
}

impl SchemaIntrospectable for AppDb {
    async fn db_info(&self) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.db_info().await,
            AppDb::Remote(remote) => remote.query_raw("INFO FOR DB").await,
        }
    }

    async fn table_info(
        &self,
        table: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.table_info(table).await,
            AppDb::Remote(remote) => remote.query_raw(&format!("INFO FOR TABLE {table}")).await,
        }
    }

    async fn defined_tables(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let info = self.db_info().await?;
        if let Some(tables_obj) = info.get("tables").and_then(|t| t.as_object()) {
            Ok(tables_obj.keys().cloned().collect())
        } else {
            Ok(Vec::new())
        }
    }

    async fn execute_query(
        &self,
        sql: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => local.execute_query(sql).await,
            AppDb::Remote(remote) => remote.query_raw(sql).await,
        }
    }
}

/// Retrieves the database schema information using `INFO FOR DB`.
pub async fn get_db_info<T: SchemaIntrospectable>(
    db: &T,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    db.db_info().await
}

/// Retrieves the schema definition for a specific table using `INFO FOR TABLE <table_name>`.
pub async fn get_table_info<T: SchemaIntrospectable>(
    db: &T,
    table: &str,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    db.table_info(table).await
}

/// Helper to get the list of defined table names from the database schema.
pub async fn get_defined_tables<T: SchemaIntrospectable>(
    db: &T,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    db.defined_tables().await
}

/// Executes arbitrary SurrealQL queries (including DDL statements like `DEFINE TABLE` and `DEFINE FIELD`).
pub async fn execute_surrealql<T: SchemaIntrospectable>(
    db: &T,
    sql: &str,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    db.execute_query(sql).await
}

/// Masks single- and double-quoted string literals with ASCII spaces so keyword
/// detection cannot match text inside an existing `COMMENT` or `WHERE` string literal.
/// Preserves exact byte indices for all unquoted portions of `def`.
fn mask_quoted_segments(def: &str) -> String {
    let mut masked = def.as_bytes().to_vec();
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;

    for b in &mut masked {
        match in_quote {
            Some(q) => {
                let cur = *b;
                *b = b' ';
                if escaped {
                    escaped = false;
                } else if cur == b'\\' {
                    escaped = true;
                } else if cur == q {
                    in_quote = None;
                }
            }
            None => {
                if *b == b'\'' || *b == b'"' {
                    in_quote = Some(*b);
                    *b = b' ';
                }
            }
        }
    }

    // Replacing only ASCII quote bytes and bytes inside quote spans preserves valid UTF-8.
    String::from_utf8(masked).unwrap_or_else(|_| def.to_string())
}

/// Extracts `(start_byte, end_byte, upper_token)` for standalone identifier/keyword tokens.
fn collect_upper_tokens(upper: &str) -> Vec<(usize, usize, &str)> {
    let mut tokens = Vec::new();
    let mut tok_start: Option<usize> = None;

    for (idx, ch) in upper.char_indices() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            if tok_start.is_none() {
                tok_start = Some(idx);
            }
        } else if let Some(start) = tok_start.take() {
            tokens.push((start, idx, &upper[start..idx]));
        }
    }
    if let Some(start) = tok_start {
        tokens.push((start, upper.len(), &upper[start..]));
    }
    tokens
}

/// Builds a `DEFINE TABLE OVERWRITE` statement that sets `COMMENT '{escaped_comment}'`
/// while preserving existing `TYPE`, `SCHEMAFULL`/`SCHEMALESS`, and `PERMISSIONS` clauses.
pub fn build_preserve_table_comment_sql(
    table: &str,
    escaped_comment: &str,
    existing_def: Option<&str>,
) -> String {
    let Some(def) = existing_def.map(str::trim).filter(|s| !s.is_empty()) else {
        return format!("DEFINE TABLE OVERWRITE {table} COMMENT '{escaped_comment}';");
    };

    let masked = mask_quoted_segments(def);
    let upper = masked.to_ascii_uppercase();
    let tokens = collect_upper_tokens(&upper);

    let mut type_clause: Option<String> = None;
    let mut schema_clause: Option<&'static str> = None;
    let mut permissions_clause: Option<String> = None;

    for (i, &(_start, _end, tok)) in tokens.iter().enumerate() {
        if type_clause.is_none()
            && tok == "TYPE"
            && let Some(&(next_start, _next_end, next_tok)) = tokens.get(i + 1)
        {
            match next_tok {
                "NORMAL" => type_clause = Some("TYPE NORMAL".to_string()),
                "ANY" => type_clause = Some("TYPE ANY".to_string()),
                "RELATION" => {
                    let clause_end = tokens[i + 2..]
                        .iter()
                        .find(|&&(_, _, t)| {
                            matches!(
                                t,
                                "DROP"
                                    | "SCHEMAFULL"
                                    | "SCHEMALESS"
                                    | "COMMENT"
                                    | "GRAPHQL_ALIAS"
                                    | "GRAPHQL_DEPRECATED"
                                    | "AS"
                                    | "CHANGEFEED"
                                    | "PERMISSIONS"
                            )
                        })
                        .map(|&(s, _, _)| s)
                        .unwrap_or(def.len());
                    let extra = def[next_start + "RELATION".len()..clause_end]
                        .trim()
                        .trim_end_matches(';')
                        .trim();
                    if extra.is_empty() {
                        type_clause = Some("TYPE RELATION".to_string());
                    } else {
                        type_clause = Some(format!("TYPE RELATION {extra}"));
                    }
                }
                _ => {}
            }
        }

        if schema_clause.is_none() {
            if tok == "SCHEMAFULL" {
                schema_clause = Some("SCHEMAFULL");
            } else if tok == "SCHEMALESS" {
                schema_clause = Some("SCHEMALESS");
            }
        }

        if permissions_clause.is_none() && tok == "PERMISSIONS" {
            let perm_start = tokens[i].0;
            let next_clause_end = tokens[i + 1..]
                .iter()
                .find(|&&(_, _, t)| {
                    matches!(
                        t,
                        "COMMENT"
                            | "SCHEMAFULL"
                            | "SCHEMALESS"
                            | "DROP"
                            | "GRAPHQL_ALIAS"
                            | "GRAPHQL_DEPRECATED"
                            | "CHANGEFEED"
                    )
                })
                .map(|&(s, _, _)| s)
                .unwrap_or(def.len());
            let semi_end = masked[perm_start..next_clause_end]
                .find(';')
                .map(|rel| perm_start + rel)
                .unwrap_or(next_clause_end);
            let raw_perm = def[perm_start..semi_end].trim();
            if !raw_perm.is_empty() {
                permissions_clause = Some(raw_perm.to_string());
            }
        }
    }

    let mut parts = vec![format!("DEFINE TABLE OVERWRITE {table}")];
    if let Some(t) = type_clause {
        parts.push(t);
    }
    if let Some(s) = schema_clause {
        parts.push(s.to_string());
    }
    parts.push(format!("COMMENT '{escaped_comment}'"));
    if let Some(p) = permissions_clause {
        parts.push(p);
    }

    format!("{};", parts.join(" "))
}

/// Sets or updates the COMMENT on a SurrealDB table to document the prompt used,
/// preserving existing table definitions (`TYPE`, `SCHEMAFULL`/`SCHEMALESS`, `PERMISSIONS`).
pub async fn set_table_comment<T: SchemaIntrospectable>(
    db: &T,
    table: &str,
    comment: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let escaped = escape_surreal_str(comment);
    let db_info = db.db_info().await.ok();
    let existing_def = db_info
        .as_ref()
        .and_then(|info| info.get("tables"))
        .and_then(|tables| tables.get(table))
        .and_then(|v| v.as_str());
    let sql = build_preserve_table_comment_sql(table, &escaped, existing_def);
    db.execute_query(&sql).await?;
    Ok(())
}

/// Metadata summary for a table schema.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TableSchemaSummary {
    pub table_name: String,
    pub comment: String,
    pub fields: Vec<String>,
    pub field_names: Vec<String>,
    pub raw_info: serde_json::Value,
}

/// Introspects table schema and extracts field names and the table comment.
pub async fn get_table_schema_summary<T: SchemaIntrospectable>(
    db: &T,
    table: &str,
) -> Result<TableSchemaSummary, Box<dyn std::error::Error>> {
    let raw_info = db.table_info(table).await?;
    let db_info = db.db_info().await?;

    let mut fields = Vec::new();
    let mut field_names = Vec::new();
    if let Some(fields_obj) = raw_info.get("fields").and_then(|f| f.as_object()) {
        for (field_name, field_val) in fields_obj {
            field_names.push(field_name.clone());
            if let Some(def_str) = field_val.as_str() {
                fields.push(format!("{field_name} ({def_str})"));
            } else {
                fields.push(field_name.clone());
            }
        }
    }

    let mut comment = String::new();
    if let Some(tables_obj) = db_info.get("tables").and_then(|t| t.as_object())
        && let Some(tbl_def) = tables_obj.get(table)
    {
        let def_str = tbl_def.as_str().unwrap_or_default();
        if let Some(c_idx) = def_str.find("COMMENT ") {
            let after_kw = def_str[c_idx + 8..].trim_start();
            let mut chars = after_kw.chars();
            if let Some(quote) = chars.next().filter(|&c| c == '\'' || c == '"') {
                let mut extracted = String::new();
                let mut escaped = false;
                for ch in chars {
                    if escaped {
                        extracted.push(ch);
                        escaped = false;
                    } else if ch == '\\' {
                        escaped = true;
                    } else if ch == quote {
                        break;
                    } else {
                        extracted.push(ch);
                    }
                }
                comment = extracted;
            }
        }
    }

    Ok(TableSchemaSummary {
        table_name: table.to_string(),
        comment,
        fields,
        field_names,
        raw_info,
    })
}
