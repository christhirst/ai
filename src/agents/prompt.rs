use crate::agents::error::AgentError;
use crate::agents::runtime::{AgentRunOptions, execute_agent_prompt, resolve_provider_and_model};
use crate::config::{AppConfig, ModelProvider};

pub(crate) struct StandaloneRunContext {
    pub options: AgentRunOptions,
    pub model: String,
    pub base_url: Option<String>,
    pub label: &'static str,
}

pub(crate) fn build_standalone_context(
    config: &AppConfig,
    enable_gemini_grounding: bool,
) -> Result<StandaloneRunContext, AgentError> {
    let mut options = AgentRunOptions::new();
    if let Some(preamble) = &config.preamble {
        options = options.with_preamble(preamble);
    }
    if let Some(temperature) = config.temperature {
        options = options.with_temperature(temperature);
    }

    match config.provider {
        ModelProvider::Gemini => {
            let (_, model) = resolve_provider_and_model(config, None, None)?;
            options = options.with_enable_grounding(enable_gemini_grounding);
            Ok(StandaloneRunContext {
                options,
                model,
                base_url: None,
                label: "Gemini",
            })
        }
        ModelProvider::Qwen => {
            let (_, model) = resolve_provider_and_model(config, None, None)?;
            options = options.with_enable_grounding(true);
            Ok(StandaloneRunContext {
                options,
                model,
                base_url: Some(config.qwen_base_url.clone()),
                label: "Qwen",
            })
        }
        ModelProvider::Local1 | ModelProvider::Local2 => {
            let (local_cfg, label) = match config.provider {
                ModelProvider::Local1 => (
                    config.local1.as_ref().ok_or_else(|| {
                        AgentError::Config(
                            "Local1 configuration is missing in config.toml or environment variables"
                                .to_string(),
                        )
                    })?,
                    "Local1",
                ),
                ModelProvider::Local2 => (
                    config.local2.as_ref().ok_or_else(|| {
                        AgentError::Config(
                            "Local2 configuration is missing in config.toml or environment variables"
                                .to_string(),
                        )
                    })?,
                    "Local2",
                ),
                _ => unreachable!(),
            };
            let model = local_cfg
                .model
                .as_deref()
                .unwrap_or(&config.model)
                .to_string();
            let base_url = local_cfg
                .base_url
                .as_deref()
                .unwrap_or("http://localhost:8000/v1")
                .to_string();
            options = options
                .with_model(model.clone())
                .with_base_url(base_url.clone());

            Ok(StandaloneRunContext {
                options,
                model,
                base_url: Some(base_url),
                label,
            })
        }
    }
}

/// Executes the standard (untyped) text prompt variant using the shared agent runtime.
pub async fn run(config: &AppConfig) -> Result<String, Box<dyn std::error::Error>> {
    let ctx = build_standalone_context(config, false)?;

    match &ctx.base_url {
        Some(base_url) => println!(
            "Provider: {} | Model: {} (base_url: {base_url})",
            config.provider, ctx.model
        ),
        None => println!("Provider: {} | Model: {}", config.provider, ctx.model),
    }
    println!("Sending request to {}...", ctx.label);

    let outcome = execute_agent_prompt(config, "", &config.prompt.query, &ctx.options).await?;
    println!("\nAgent Response:\n{}", outcome.raw_response);
    Ok(outcome.raw_response)
}
