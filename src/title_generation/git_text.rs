//! Commit messages and pull request descriptions drafted by the provider the
//! user selected in settings, as the reference's `GitManager` asks
//! `TextGeneration` for them.
use super::runner;
use crate::workspace::{GitTextGenerate, GitTextGenerator, GitTextKind, WorkspaceFuture};
use serde_json::Value;
use std::sync::{Arc, Weak};

struct SettingsGenerator {
    state: Weak<crate::AppState>,
    project_id: String,
}

/// The generator for git workflows of `project_id` (empty when the request
/// names no project: the global settings apply).
pub(crate) fn generator(state: &Arc<crate::AppState>, project_id: &str) -> GitTextGenerator {
    GitTextGenerator(Arc::new(SettingsGenerator {
        state: Arc::downgrade(state),
        project_id: project_id.to_owned(),
    }))
}

/// The model git text runs with: the source control writer's selection when
/// one is set, else the project's text generation selection.
pub(crate) fn selection(settings: &Value, project_id: &str) -> Value {
    let writer = &settings["sourceControlWriterModelSelection"];
    if writer.is_object() {
        return writer.clone();
    }
    super::project_setting(settings, project_id, "textGenerationModelSelection")
}

/// The instruction `sourceControlWritingStyle` adds to the prompt, if any.
/// A legacy plain string is custom instructions.
pub(crate) fn style_instruction(style: &Value) -> Option<String> {
    let (mode, custom) = match style {
        Value::String(text) => ("custom", text.as_str()),
        _ => (
            style["mode"].as_str().unwrap_or("repo_conventions"),
            style["customInstructions"].as_str().unwrap_or_default(),
        ),
    };
    match mode {
        "conventional_commits" => {
            Some("Follow the Conventional Commits specification (type(scope): subject).".to_owned())
        }
        "custom" if !custom.trim().is_empty() => Some(custom.trim().to_owned()),
        _ => None,
    }
}

impl GitTextGenerate for SettingsGenerator {
    fn generate(
        &self,
        cwd: String,
        kind: GitTextKind,
        prompt: String,
    ) -> WorkspaceFuture<'static, Result<Value, String>> {
        let state = self.state.clone();
        let project_id = self.project_id.clone();
        Box::pin(async move {
            let state = state
                .upgrade()
                .ok_or_else(|| "The server is shutting down.".to_owned())?;
            let settings = state.settings.internal().map_err(|e| e.to_string())?;
            let style = super::project_setting(&settings, &project_id, "sourceControlWritingStyle");
            let prompt = match style_instruction(&style) {
                Some(instruction) => format!("{instruction}\n\n{prompt}"),
                None => prompt,
            };
            runner::generate_git_text(
                &state,
                &settings,
                runner::Request {
                    cwd: &cwd,
                    prompt: &prompt,
                    attachments: &[],
                    selection: selection(&settings, &project_id),
                    project_id: &project_id,
                    output: match kind {
                        GitTextKind::CommitMessage => runner::OutputKind::CommitMessage,
                        GitTextKind::PullRequest => runner::OutputKind::PullRequest,
                    },
                },
            )
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_writer_selection_wins_over_the_text_generation_selection() {
        let writer = json!({"instanceId": "claudeAgent", "model": "claude-haiku-5-5"});
        let text = json!({"instanceId": "codex", "model": "gpt-6-luna"});
        let settings = json!({
            "sourceControlWriterModelSelection": writer,
            "textGenerationModelSelection": text,
        });
        assert_eq!(selection(&settings, ""), writer);
        let settings = json!({
            "sourceControlWriterModelSelection": null,
            "textGenerationModelSelection": text,
        });
        assert_eq!(selection(&settings, ""), text);
    }

    #[test]
    fn writing_style_becomes_an_instruction_only_when_it_asks_for_one() {
        assert_eq!(
            style_instruction(&json!({"mode": "repo_conventions"})),
            None
        );
        assert_eq!(
            style_instruction(&json!({"mode": "custom", "customInstructions": " "})),
            None
        );
        assert_eq!(
            style_instruction(&json!({"mode": "custom", "customInstructions": " Be terse. "})),
            Some("Be terse.".to_owned())
        );
        assert_eq!(
            style_instruction(&json!("Use emoji.")),
            Some("Use emoji.".to_owned())
        );
        assert!(style_instruction(&json!({"mode": "conventional_commits"}))
            .is_some_and(|s| s.contains("Conventional Commits")));
    }
}
