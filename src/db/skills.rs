use crate::db::{AppDb, decode_remote_records, escape_surreal_str, take_local_records};
use serde::{Deserialize, Serialize};
use surrealdb_types::SurrealValue;

pub const TABLE_AGENT_SKILLS: &str = "_agent_skills";

/// Database-backed markdown skill playbook loaded progressively by [`crate::agents::ManagerAgent`].
#[derive(Debug, Clone, Serialize, Deserialize, SurrealValue, PartialEq)]
pub struct AgentSkill {
    pub name: String,
    pub description: String,
    pub content: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub source_url: Option<String>,
    #[serde(default = "default_skill_enabled")]
    pub enabled: bool,
    pub updated_at: String,
}

fn default_skill_enabled() -> bool {
    true
}

/// Result of parsing optional YAML frontmatter from an uploaded `SKILL.md` document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSkillMarkdown {
    pub name: Option<String>,
    pub description: Option<String>,
    pub body: String,
}

/// Validates and normalizes a skill name slug (`[a-z0-9][a-z0-9_-]{0,63}`).
pub fn normalize_and_validate_skill_name(raw: &str) -> Result<String, String> {
    let normalized = raw.trim().to_ascii_lowercase();
    if normalized.is_empty() {
        return Err("Skill name must not be empty".to_string());
    }
    if normalized.len() > 64 {
        return Err(format!(
            "Skill name '{normalized}' is too long (maximum 64 characters)"
        ));
    }
    let mut chars = normalized.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_alphanumeric() {
        return Err(format!(
            "Skill name '{normalized}' must start with an ASCII letter or digit"
        ));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        return Err(format!(
            "Skill name '{normalized}' may only contain ASCII letters, digits, hyphens, and underscores"
        ));
    }
    Ok(normalized)
}

fn unquote_yaml_value(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        trimmed[1..trimmed.len() - 1].to_string()
    } else {
        trimmed.to_string()
    }
}

/// Parses optional leading YAML frontmatter (`---\nname: ...\ndescription: ...\n---`)
/// from a `SKILL.md` file (such as those from `alphaXiv/OpenResearch` or `agentskills.io`).
pub fn parse_skill_markdown(raw: &str) -> ParsedSkillMarkdown {
    let stripped_bom = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let normalized = stripped_bom.replace("\r\n", "\n");
    let trimmed_start = normalized.trim_start_matches('\n');

    let Some(after_open) = trimmed_start.strip_prefix("---\n") else {
        return ParsedSkillMarkdown {
            name: None,
            description: None,
            body: normalized.trim().to_string(),
        };
    };

    let closing_pos = after_open.find("\n---\n").map(|pos| (pos, 5)).or_else(|| {
        after_open
            .ends_with("\n---")
            .then(|| (after_open.len() - 4, 4))
    });

    let Some((pos, delim_len)) = closing_pos else {
        return ParsedSkillMarkdown {
            name: None,
            description: None,
            body: normalized.trim().to_string(),
        };
    };

    let frontmatter = &after_open[..pos];
    let body = after_open[pos + delim_len..].trim().to_string();

    let mut name = None;
    let mut description = None;
    for line in frontmatter.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        match key.trim().to_ascii_lowercase().as_str() {
            "name" if name.is_none() => {
                let v = unquote_yaml_value(value);
                if !v.is_empty() {
                    name = Some(v);
                }
            }
            "description" if description.is_none() => {
                let v = unquote_yaml_value(value);
                if !v.is_empty() {
                    description = Some(v);
                }
            }
            _ => {}
        }
    }

    ParsedSkillMarkdown {
        name,
        description,
        body,
    }
}

/// Inserts or replaces an [`AgentSkill`] in SurrealDB (`_agent_skills`) keyed by normalized `name`.
pub async fn upsert_skill(
    db: &AppDb,
    skill: &AgentSkill,
) -> Result<AgentSkill, Box<dyn std::error::Error>> {
    let valid_name = normalize_and_validate_skill_name(&skill.name)?;
    if skill.content.trim().is_empty() {
        return Err("Skill content must not be empty".into());
    }

    let normalized_skill = AgentSkill {
        name: valid_name.clone(),
        description: skill.description.trim().to_string(),
        content: skill.content.trim().to_string(),
        tags: skill
            .tags
            .iter()
            .map(|t| t.trim().to_ascii_lowercase())
            .filter(|t| !t.is_empty())
            .collect(),
        source_url: skill
            .source_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string),
        enabled: skill.enabled,
        updated_at: if skill.updated_at.trim().is_empty() {
            chrono::Utc::now().to_rfc3339()
        } else {
            skill.updated_at.trim().to_string()
        },
    };

    match db {
        AppDb::Local(local) => {
            let _ = local
                .query(format!(
                    "DELETE FROM {TABLE_AGENT_SKILLS} WHERE name = $name"
                ))
                .bind(("name", valid_name))
                .await;
            let _: Option<AgentSkill> = local
                .create(TABLE_AGENT_SKILLS)
                .content(normalized_skill.clone())
                .await?;
            Ok(normalized_skill)
        }
        AppDb::Remote(remote) => {
            let esc_name = escape_surreal_str(&valid_name);
            let json = serde_json::to_string(&normalized_skill)?;
            let sql = format!(
                "DELETE FROM {TABLE_AGENT_SKILLS} WHERE name = '{esc_name}'; \
                 INSERT INTO {TABLE_AGENT_SKILLS} {json};"
            );
            let _ = remote.query_raw(&sql).await?;
            Ok(normalized_skill)
        }
    }
}

/// Lists skills from `_agent_skills` sorted by `name ASC`.
pub async fn list_skills(
    db: &AppDb,
    enabled_only: bool,
    tag_filter: Option<&str>,
) -> Result<Vec<AgentSkill>, Box<dyn std::error::Error>> {
    let tag = tag_filter
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty());

    let mut skills: Vec<AgentSkill> = match db {
        AppDb::Local(local) => {
            let mut resp = if enabled_only {
                local
                    .query(format!(
                        "SELECT * FROM {TABLE_AGENT_SKILLS} WHERE enabled = true ORDER BY name ASC"
                    ))
                    .await?
            } else {
                local
                    .query(format!(
                        "SELECT * FROM {TABLE_AGENT_SKILLS} ORDER BY name ASC"
                    ))
                    .await?
            };
            take_local_records(&mut resp, "list_skills")?
        }
        AppDb::Remote(remote) => {
            let sql = if enabled_only {
                format!(
                    "SELECT * FROM {TABLE_AGENT_SKILLS} WHERE enabled = true ORDER BY name ASC;"
                )
            } else {
                format!("SELECT * FROM {TABLE_AGENT_SKILLS} ORDER BY name ASC;")
            };
            let res = match remote.query_raw(&sql).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(Vec::new()),
                Err(e) => return Err(e),
            };
            decode_remote_records(res, "list_skills")?
        }
    };

    if let Some(ref t) = tag {
        skills.retain(|s| s.tags.iter().any(|st| st.eq_ignore_ascii_case(t)));
    }
    skills.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(skills)
}

/// Retrieves a single skill by name from `_agent_skills`.
pub async fn get_skill(
    db: &AppDb,
    name: &str,
) -> Result<Option<AgentSkill>, Box<dyn std::error::Error>> {
    let valid_name = normalize_and_validate_skill_name(name)?;
    let items: Vec<AgentSkill> = match db {
        AppDb::Local(local) => {
            let mut resp = local
                .query(format!(
                    "SELECT * FROM {TABLE_AGENT_SKILLS} WHERE name = $name LIMIT 1"
                ))
                .bind(("name", valid_name))
                .await?;
            take_local_records(&mut resp, "get_skill")?
        }
        AppDb::Remote(remote) => {
            let esc = escape_surreal_str(&valid_name);
            let sql = format!("SELECT * FROM {TABLE_AGENT_SKILLS} WHERE name = '{esc}' LIMIT 1;");
            let res = match remote.query_raw(&sql).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(None),
                Err(e) => return Err(e),
            };
            decode_remote_records(res, "get_skill")?
        }
    };
    Ok(items.into_iter().next())
}

/// Deletes a skill by name from `_agent_skills`. Returns `true` if a record was removed.
pub async fn delete_skill(db: &AppDb, name: &str) -> Result<bool, Box<dyn std::error::Error>> {
    let valid_name = normalize_and_validate_skill_name(name)?;
    let deleted: Vec<AgentSkill> = match db {
        AppDb::Local(local) => {
            let mut resp = local
                .query(format!(
                    "DELETE FROM {TABLE_AGENT_SKILLS} WHERE name = $name RETURN BEFORE"
                ))
                .bind(("name", valid_name))
                .await?;
            take_local_records(&mut resp, "delete_skill")?
        }
        AppDb::Remote(remote) => {
            let esc = escape_surreal_str(&valid_name);
            let sql =
                format!("DELETE FROM {TABLE_AGENT_SKILLS} WHERE name = '{esc}' RETURN BEFORE;");
            let res = match remote.query_raw(&sql).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(false),
                Err(e) => return Err(e),
            };
            decode_remote_records(res, "delete_skill")?
        }
    };
    Ok(!deleted.is_empty())
}
