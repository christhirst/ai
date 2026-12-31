pub mod engine;
pub mod topics;
pub mod types;

pub use engine::{AutonomousResearchEngine, InitializedAutonomousGoal};
pub use topics::{TopicProfile, build_autonomous_role_registry, resolve_topic_profile_from_inputs};
pub use types::{
    AutonomousGoalConfig, AutonomousGoalReport, AutonomousProgressEvent, AutonomousRoundSummary,
    TopicUpdateConfig, TopicUpdateEntryReport, TopicUpdateReport, VerifiedEntryReport,
    VerifyEntriesConfig, VerifyEntriesReport,
};
