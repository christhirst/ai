use crate::agents::manager::spawn_tool::ManagerToolError;
use crate::db::{AppDb, get_skill, list_skills};
use rig::tool::{PortableTool, ToolErrorKind, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

fn map_skill_error(error: ManagerToolError) -> ToolExecutionError {
    let msg = error.to_string();
    let kind = match error {
        ManagerToolError::InvalidArgs(_) => ToolErrorKind::InvalidArgs,
        ManagerToolError::RoleNotFound(_) => ToolErrorKind::NotFound,
        _ => ToolErrorKind::Other,
    };
    ToolExecutionError::new(kind, msg)
}

/// Arguments for [`ListSkillsTool`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListSkillsArgs {
    /// Optional tag filter.
    #[serde(default)]
    pub tag: Option<String>,
}

/// Compact metadata summary of a stored skill.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillSummary {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
}

/// Output returned by [`ListSkillsTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListSkillsOutput {
    pub skills: Vec<SkillSummary>,
}

/// Rig tool allowing `ManagerAgent` to discover enabled skills stored in SurrealDB (`_agent_skills`).
#[derive(Clone)]
pub struct ListSkillsTool {
    db: Arc<AppDb>,
}

impl ListSkillsTool {
    pub fn new(db: Arc<AppDb>) -> Self {
        Self { db }
    }
}

impl PortableTool for ListSkillsTool {
    const NAME: &'static str = "list_skills";
    type Args = ListSkillsArgs;
    type Output = ListSkillsOutput;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "List available domain research skills/playbooks stored in the database. Call read_skill(name) to load a skill's full instructions on demand."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "tag": {
                    "type": "string",
                    "description": "Optional tag to filter available skills."
                }
            }
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_skill_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let skills = list_skills(&self.db, true, args.tag.as_deref())
            .await
            .map_err(|e| ManagerToolError::Execution(format!("Failed to list skills: {e}")))?;

        Ok(ListSkillsOutput {
            skills: skills
                .into_iter()
                .map(|s| SkillSummary {
                    name: s.name,
                    description: s.description,
                    tags: s.tags,
                })
                .collect(),
        })
    }
}

/// Arguments for [`ReadSkillTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadSkillArgs {
    /// Skill name slug stored in SurrealDB `_agent_skills`.
    pub name: String,
}

/// Output returned by [`ReadSkillTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadSkillOutput {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
    pub content: String,
}

/// Rig tool allowing `ManagerAgent` to progressively load a full skill playbook from SurrealDB.
#[derive(Clone)]
pub struct ReadSkillTool {
    db: Arc<AppDb>,
}

impl ReadSkillTool {
    pub fn new(db: Arc<AppDb>) -> Self {
        Self { db }
    }
}

impl PortableTool for ReadSkillTool {
    const NAME: &'static str = "read_skill";
    type Args = ReadSkillArgs;
    type Output = ReadSkillOutput;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "Load the full markdown instructions of an enabled skill stored in the database by name."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Skill name slug (e.g. 'orx-lit-review')."
                }
            },
            "required": ["name"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_skill_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let name = args.name.trim();
        if name.is_empty() {
            return Err(ManagerToolError::InvalidArgs(
                "skill name must not be empty".to_string(),
            ));
        }

        let skill = get_skill(&self.db, name)
            .await
            .map_err(|e| ManagerToolError::InvalidArgs(format!("Invalid skill request: {e}")))?;

        let Some(skill) = skill else {
            return Err(ManagerToolError::RoleNotFound(format!(
                "Skill '{name}' not found in database"
            )));
        };

        if !skill.enabled {
            return Err(ManagerToolError::InvalidArgs(format!(
                "Skill '{name}' is currently disabled"
            )));
        }

        Ok(ReadSkillOutput {
            name: skill.name,
            description: skill.description,
            tags: skill.tags,
            content: skill.content,
        })
    }
}
