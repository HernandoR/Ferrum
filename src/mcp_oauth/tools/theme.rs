//! The reference's theme toolkit (`toolkits/theme/handlers.ts`): T3 Code's
//! own themes, read and set by an agent.
use super::super::themes;
use super::super::ThemeRefusal;
use super::*;

fn theme_failure(refusal: ThemeRefusal) -> Refusal {
    match refusal {
        ThemeRefusal::Refused(message) => failure("invalid_request", message),
        ThemeRefusal::NotSelected => failure(
            "orchestration_error",
            "The operation could not be completed.",
        ),
    }
}

pub(super) async fn read<S: McpHost>(host: &Arc<S>, a: &Value) -> Outcome {
    let theme_id = arg_str(a, "themeId")?.map(str::to_owned);
    let (published, theme, dir) = host.theme_read(theme_id).await.map_err(theme_failure)?;
    let mut out = json!({
        "current": host.settings()["defaultTheme"].as_str().unwrap_or(""),
        "sidebarRowLayout":host.settings().get("defaultSidebarRowLayout").filter(|v|v.as_object().is_some_and(|m|!m.is_empty())).unwrap_or(&themes::CONSTANTS["sidebarRowLayout"]),
        "builtIn": themes::built_in(),
        "published": published.iter().map(|t| json!({
            "id": t["id"],
            "name": t["name"],
            "hasCss": t["css"].as_str().is_some_and(|css| !css.is_empty()),
            "hasBackground": t.get("background").is_some(),
        })).collect::<Vec<_>>(),
        "themesDir": dir,
        "guide": themes::guide(),
    });
    if let Some(mut theme) = theme {
        if let Some(object) = theme.as_object_mut() {
            object.remove("id");
            object.remove("background");
        }
        out["theme"] = theme;
    }
    Ok(out)
}

pub(super) async fn set<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    // The theme file is decoded with the reference's schema, which the
    // advertised one only outlines; the other arguments as advertised.
    let mut rest = a.as_object().cloned().unwrap_or_default();
    let theme = rest.remove("theme").filter(|t| !t.is_null());
    arguments::check("t3_theme_set", &Value::Object(rest), &[])?;
    // `themeId` is an `EnvironmentThemeId`, whose pattern the advertised schema leaves out.
    if arg_str(a, "themeId")?.is_some_and(|id| !themes::valid_id(id)) {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_theme_set': Expected a string matching the RegExp ^(?!(?:system|light|dark)$)[a-z0-9](?:[a-z0-9-]{0,47})$\n  at [\"themeId\"]".into(),
        ));
    }
    let theme = match theme {
        Some(theme) => Some(themes::decode_file(&theme, &["theme"]).map_err(|problem| {
            Refusal::Rpc(
                -32602,
                format!("Invalid parameters for tool 't3_theme_set': {problem}"),
            )
        })?),
        None => None,
    };
    projects::environment_writer(&**host, caller, Some(projects::NOT_LINKED_WHAT)).await?;
    let theme_id = arg_str(a, "themeId")?.map(str::to_owned);
    let appearance = arg_str(a, "appearance")?.map(str::to_owned);
    let layout = a.get("sidebarRowLayout").filter(|v| !v.is_null());
    if theme_id.is_none() && (theme.is_some() || (appearance.is_none() && layout.is_none())) {
        return Err(failure(
            "invalid_request",
            "Give `themeId`, `appearance`, `sidebarRowLayout`, or several. `theme` needs a `themeId`.",
        ));
    }
    if let Some(layout) = layout {
        validate_layout(layout).map_err(|reason| {
            failure(
                "invalid_request",
                format!("`sidebarRowLayout` was not set: {reason}"),
            )
        })?;
    }
    let published = theme.is_some();
    host.theme_apply(theme_id.clone(), theme, appearance.clone(), layout.cloned())
        .await
        .map_err(theme_failure)?;
    let mut out = json!({});
    if let Some(id) = theme_id {
        out["themeId"] = json!(id);
    }
    if let Some(appearance) = appearance {
        out["appearance"] = json!(appearance);
    }
    out["published"] = json!(published);
    Ok(out)
}

fn validate_layout(layout: &Value) -> Result<(), String> {
    const ITEMS: [&str; 12] = [
        "title",
        "projectIcon",
        "projectName",
        "environment",
        "branch",
        "terminals",
        "pullRequest",
        "issues",
        "agents",
        "subagents",
        "time",
        "spacer",
    ];
    let lines = layout.as_object().ok_or("Expected object")?;
    if lines.is_empty() {
        return Ok(());
    }
    let mut placed = std::collections::HashSet::new();
    let mut spacers = 0;
    for (line, values) in lines {
        let items = values.as_array().ok_or("Expected array")?;
        if line == "keep" {
            if !(items.is_empty()
                || (items.len() == 2
                    && items.contains(&json!("middle"))
                    && items.contains(&json!("bottom"))))
            {
                return Err("`keep` must be [] or [\"middle\", \"bottom\"].".into());
            }
            continue;
        }
        if !matches!(line.as_str(), "top" | "middle" | "bottom" | "hidden") {
            return Err(format!(
                "{line:?} is not a line. Use top, middle, bottom, hidden, keep."
            ));
        }
        for item in items {
            let item = item.as_str().ok_or("Expected string")?;
            let mut parts = item.split(':');
            let id = parts.next().unwrap_or_default();
            let form = parts.next();
            if !ITEMS.contains(&id) || parts.next().is_some() {
                return Err(format!(
                    "{item:?} is not an item. Use {}.",
                    ITEMS.join(", ")
                ));
            }
            if let Some(form) = form {
                let Some(forms) = themes::CONSTANTS["forms"][id].as_array() else {
                    return Err(format!("{id:?} has no forms."));
                };
                if !forms.iter().any(|f| f == form) {
                    let allowed = forms
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ");
                    return Err(format!("{id:?} takes the forms {allowed}, not {form:?}."));
                }
            }
            if id == "spacer" {
                if line == "hidden" {
                    return Err("A spacer cannot be hidden. Leave it out.".into());
                }
                spacers += 1;
                if spacers > 6 {
                    return Err("Use at most 6 spacers.".into());
                }
            } else if id == "title" && line == "hidden" {
                return Err("The title cannot be hidden.".into());
            } else if !placed.insert(id) {
                return Err(format!("{id:?} appears more than once."));
            }
        }
    }
    let missing = ITEMS
        .into_iter()
        .filter(|id| *id != "spacer" && !placed.contains(id))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(format!(
            "Place every item. Missing: {}. Put ones to hide in \"hidden\".",
            missing.join(", ")
        ));
    }
    Ok(())
}
