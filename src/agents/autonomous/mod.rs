pub mod engine;
pub mod topics;
pub mod types;

pub use engine::AutonomousResearchEngine;
pub use topics::{TopicKind, TopicProfile, build_autonomous_role_registry, resolve_topic_profile};
pub use types::{
    AutonomousGoalConfig, AutonomousGoalReport, AutonomousProgressEvent, AutonomousRoundSummary,
    VerifiedEntryReport, VerifyEntriesConfig, VerifyEntriesReport,
};
