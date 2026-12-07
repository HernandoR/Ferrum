//! The provider model manifest: the copy bundled with this build, decoded once.
//! It is the model catalog and sets Claude's launch options. The reference
//! server (`ModelManifest.ts`) also refreshes it from upstream's `main` branch
//! and caches that copy on disk; this fork does not, so no upstream file can
//! change the catalog or the launch options at run time. A new catalog ships
//! with a new build.
use serde_json::{json, Map, Value};
use std::cmp::Ordering;
use std::sync::{Arc, LazyLock};

const MODEL_NEW_BADGE_DURATION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// The manifest shipped with this build, a copy of the pinned reference's.
pub(crate) static BUNDLED: LazyLock<Arc<Value>> = LazyLock::new(|| {
    let raw: Value = serde_json::from_str(include_str!("../contracts/model-manifest.json"))
        .expect("bundled model manifest is JSON");
    Arc::new(decode(&raw).expect("bundled model manifest is valid"))
});

// ---------------------------------------------------------------------------
// Decoding

fn trimmed(value: &Value) -> Option<String> {
    let s = value.as_str()?.trim();
    (!s.is_empty()).then(|| s.to_owned())
}

fn opt_trimmed(object: &Map<String, Value>, key: &str) -> Result<Option<String>, ()> {
    match object.get(key) {
        None => Ok(None),
        Some(value) => trimmed(value).map(Some).ok_or(()),
    }
}

fn trimmed_array(value: &Value) -> Option<Vec<Value>> {
    value
        .as_array()?
        .iter()
        .map(|v| trimmed(v).map(Value::String))
        .collect()
}

fn decode_choice(value: &Value) -> Option<Value> {
    let o = value.as_object()?;
    let mut out = Map::new();
    out.insert("id".into(), trimmed(o.get("id")?)?.into());
    out.insert("label".into(), trimmed(o.get("label")?)?.into());
    if let Some(d) = opt_trimmed(o, "description").ok()? {
        out.insert("description".into(), d.into());
    }
    if let Some(v) = o.get("isDefault") {
        out.insert("isDefault".into(), v.as_bool()?.into());
    }
    Some(out.into())
}

/// One `ProviderOptionDescriptor`, with its keys in the contract's order and
/// unknown keys dropped, as the reference's schema decode leaves it.
fn decode_descriptor(value: &Value) -> Option<Value> {
    let o = value.as_object()?;
    let mut out = Map::new();
    out.insert("id".into(), trimmed(o.get("id")?)?.into());
    out.insert("label".into(), trimmed(o.get("label")?)?.into());
    if let Some(d) = opt_trimmed(o, "description").ok()? {
        out.insert("description".into(), d.into());
    }
    match o.get("type")?.as_str()? {
        "select" => {
            out.insert("type".into(), "select".into());
            let options = o.get("options")?.as_array()?;
            let options: Option<Vec<Value>> = options.iter().map(decode_choice).collect();
            out.insert("options".into(), options?.into());
            if let Some(v) = opt_trimmed(o, "currentValue").ok()? {
                out.insert("currentValue".into(), v.into());
            }
            if let Some(v) = o.get("promptInjectedValues") {
                out.insert("promptInjectedValues".into(), trimmed_array(v)?.into());
            }
            if let Some(v) = o.get("role") {
                (v.as_str()? == "reasoning").then_some(())?;
                out.insert("role".into(), v.clone());
            }
        }
        "boolean" => {
            out.insert("type".into(), "boolean".into());
            if let Some(v) = o.get("currentValue") {
                out.insert("currentValue".into(), v.as_bool()?.into());
            }
        }
        _ => return None,
    }
    Some(out.into())
}

fn decode_capabilities(value: &Value) -> Option<Value> {
    let o = value.as_object()?;
    let mut out = Map::new();
    if let Some(list) = o.get("optionDescriptors") {
        let list: Option<Vec<Value>> = list.as_array()?.iter().map(decode_descriptor).collect();
        out.insert("optionDescriptors".into(), list?.into());
    }
    Some(out.into())
}

/// The reference's `parseSemver`: three numeric segments after normalizing,
/// with an optional prerelease.
pub(crate) fn parse_semver(value: &str) -> Option<(u64, u64, u64, Vec<String>)> {
    let without_build = value.trim().split('+').next().unwrap_or("");
    let mut parts = without_build.splitn(2, '-');
    let main = parts.next().unwrap_or("");
    let prerelease = parts.next().unwrap_or("");
    let mut segments: Vec<&str> = main
        .split('.')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    while !segments.is_empty() && segments.len() < 3 {
        segments.push("0");
    }
    if segments.len() != 3 {
        return None;
    }
    let first = segments[0].strip_prefix('v').unwrap_or(segments[0]);
    let numbers: Option<Vec<u64>> = [first, segments[1], segments[2]]
        .iter()
        .map(|s| {
            (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                .then(|| s.parse().ok())
                .flatten()
        })
        .collect();
    let numbers = numbers?;
    let pre = prerelease
        .split('.')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    Some((numbers[0], numbers[1], numbers[2], pre))
}

pub(crate) fn compare_semver(left: &str, right: &str) -> Ordering {
    let (Some(l), Some(r)) = (parse_semver(left), parse_semver(right)) else {
        return left.cmp(right);
    };
    let base = (l.0, l.1, l.2).cmp(&(r.0, r.1, r.2));
    if base != Ordering::Equal {
        return base;
    }
    match (l.3.is_empty(), r.3.is_empty()) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        _ => {}
    }
    for i in 0..l.3.len().max(r.3.len()) {
        let (Some(a), Some(b)) = (l.3.get(i), r.3.get(i)) else {
            return l.3.len().cmp(&r.3.len());
        };
        let numeric = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        let order = match (numeric(a), numeric(b)) {
            (true, true) => (a.len(), a.as_str()).cmp(&(b.len(), b.as_str())),
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            _ => a.cmp(b),
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    Ordering::Equal
}

fn valid_string_record(value: &Value, valid: impl Fn(&Value) -> bool) -> bool {
    value
        .as_object()
        .is_some_and(|o| o.iter().all(|(k, v)| !k.trim().is_empty() && valid(v)))
}

/// `ClaudeProfileAdapterSchema`.
fn valid_claude_profile_adapter(adapter: &Value) -> bool {
    let Some(o) = adapter.as_object() else {
        return false;
    };
    let Some(code) = o.get("claudeCode") else {
        return true;
    };
    let Some(code) = code.as_object() else {
        return false;
    };
    code.get("effortMap")
        .is_none_or(|v| valid_string_record(v, |x| x.is_null() || trimmed(x).is_some()))
        && code.get("modelSuffixes").is_none_or(|v| {
            valid_string_record(v, |x| valid_string_record(x, |y| trimmed(y).is_some()))
        })
        && code
            .get("contextWindowTokens")
            .is_none_or(|v| valid_string_record(v, Value::is_number))
        && code
            .get("fixedContextWindowTokens")
            .is_none_or(Value::is_number)
}

/// `ClaudeModelAdapterSchema`: versions parse, and the minimum is below the
/// exclusive maximum.
fn valid_claude_model_adapter(adapter: &Value) -> bool {
    let Some(o) = adapter.as_object() else {
        return false;
    };
    let Some(code) = o.get("claudeCode") else {
        return true;
    };
    let Some(code) = code.as_object() else {
        return false;
    };
    let version = |key: &str| match code.get(key) {
        None => Some(None),
        Some(v) => trimmed(v).filter(|s| parse_semver(s).is_some()).map(Some),
    };
    let (Some(min), Some(max)) = (version("minVersion"), version("maxVersionExclusive")) else {
        return false;
    };
    match (min, max) {
        (Some(min), Some(max)) => compare_semver(&min, &max) == Ordering::Less,
        _ => true,
    }
}

fn decode_model(value: &Value) -> Option<Value> {
    let o = value.as_object()?;
    let mut out = Map::new();
    out.insert("slug".into(), trimmed(o.get("slug")?)?.into());
    out.insert("name".into(), trimmed(o.get("name")?)?.into());
    for key in ["shortName", "subProvider"] {
        if let Some(v) = opt_trimmed(o, key).ok()? {
            out.insert(key.into(), v.into());
        }
    }
    if let Some(v) = o.get("aliases") {
        out.insert("aliases".into(), trimmed_array(v)?.into());
    }
    let status = o.get("status")?.as_str()?;
    matches!(status, "current" | "legacy").then_some(())?;
    out.insert("status".into(), status.into());
    if let Some(v) = o.get("releasedAt") {
        out.insert("releasedAt".into(), v.as_str()?.into());
    }
    if let Some(v) = opt_trimmed(o, "profile").ok()? {
        out.insert("profile".into(), v.into());
    }
    if let Some(v) = o.get("adapter") {
        out.insert("adapter".into(), v.clone());
    }
    Some(out.into())
}

fn decode_catalog(value: &Value) -> Option<Value> {
    let o = value.as_object()?;
    let mut out = Map::new();
    if let Some(defaults) = o.get("defaults") {
        let d = defaults.as_object()?;
        let mut decoded = Map::new();
        if let Some(chat) = opt_trimmed(d, "chat").ok()? {
            decoded.insert("chat".into(), chat.into());
        }
        out.insert("defaults".into(), decoded.into());
    }
    let mut profiles = Map::new();
    for (name, profile) in o.get("profiles")?.as_object()? {
        let p = profile.as_object()?;
        let mut decoded = Map::new();
        if let Some(c) = p.get("capabilities") {
            decoded.insert("capabilities".into(), decode_capabilities(c)?);
        }
        if let Some(a) = p.get("adapter") {
            decoded.insert("adapter".into(), a.clone());
        }
        profiles.insert(name.clone(), decoded.into());
    }
    out.insert("profiles".into(), profiles.into());
    let models: Option<Vec<Value>> = o
        .get("models")?
        .as_array()?
        .iter()
        .map(decode_model)
        .collect();
    out.insert("models".into(), models?.into());
    Some(out.into())
}

/// Unique slugs, and every profile and default model that is named exists.
fn valid_references(catalog: &Value) -> bool {
    let mut slugs = std::collections::HashSet::new();
    let models_valid = catalog["models"].as_array().into_iter().flatten().all(|m| {
        let slug = m["slug"].as_str().unwrap_or_default();
        slugs.insert(slug.to_owned())
            && m["profile"]
                .as_str()
                .is_none_or(|p| catalog["profiles"].get(p).is_some())
    });
    models_valid
        && catalog["defaults"]["chat"]
            .as_str()
            .is_none_or(|chat| slugs.contains(chat))
}

/// Decode a manifest the way `ModelManifestSchema` does, or `None` where the
/// reference would reject it. The result keeps only the fields the schema
/// knows.
pub(crate) fn decode(raw: &Value) -> Option<Value> {
    let o = raw.as_object()?;
    (o.get("version")? == 1).then_some(())?;
    let mut out = Map::new();
    out.insert("version".into(), 1.into());
    if let Some(v) = o.get("updatedAt") {
        out.insert("updatedAt".into(), v.as_str()?.into());
    }
    if let Some(v) = o.get("compatibility") {
        v.as_array()?
            .iter()
            .all(|p| {
                p.as_object()
                    .is_some_and(|p| p.get("driver").is_some_and(Value::is_string))
            })
            .then_some(())?;
        out.insert("compatibility".into(), v.clone());
    }
    let current = o.get("currentModels")?.as_object()?;
    current
        .values()
        .all(|v| v.as_array().is_some_and(|a| a.iter().all(Value::is_string)))
        .then_some(())?;
    out.insert("currentModels".into(), Value::Object(current.clone()));
    if let Some(providers) = o.get("providers") {
        let mut decoded = Map::new();
        for (driver, catalog) in providers.as_object()? {
            let catalog = decode_catalog(catalog)?;
            valid_references(&catalog).then_some(())?;
            decoded.insert(driver.clone(), catalog);
        }
        if let Some(claude) = decoded.get("claudeAgent") {
            let profiles_ok = claude["profiles"].as_object().is_some_and(|p| {
                p.values()
                    .all(|p| valid_claude_profile_adapter(p.get("adapter").unwrap_or(&json!({}))))
            });
            let models_ok = claude["models"].as_array().is_some_and(|m| {
                m.iter()
                    .all(|m| valid_claude_model_adapter(m.get("adapter").unwrap_or(&json!({}))))
            });
            (profiles_ok && models_ok).then_some(())?;
        }
        out.insert("providers".into(), decoded.into());
    }
    Some(out.into())
}

/// JavaScript's `Date.parse` for the forms manifests use: an ISO date
/// (midnight UTC) or an RFC 3339 timestamp. Anything else is NaN.
fn parse_date_ms(value: &str) -> Option<i64> {
    use time::format_description::well_known::Rfc3339;
    if let Ok(t) = time::OffsetDateTime::parse(value, &Rfc3339) {
        return Some((t.unix_timestamp_nanos() / 1_000_000) as i64);
    }
    let format = time::macros::format_description!("[year]-[month]-[day]");
    time::Date::parse(value, &format)
        .ok()
        .map(|d| d.midnight().assume_utc().unix_timestamp() * 1000)
}

// ---------------------------------------------------------------------------
// Catalogs

/// `resolveProviderCatalog` followed by `catalogServerModel`: the driver's
/// models as server provider models, with new-model badges as of `now_ms`.
pub(crate) fn provider_models(manifest: &Value, driver: &str, now_ms: i64) -> Option<Vec<Value>> {
    let catalog = manifest["providers"].get(driver)?;
    let default_chat = catalog["defaults"]["chat"].as_str();
    let mut models = Vec::new();
    for entry in catalog["models"].as_array()? {
        let profile = match entry["profile"].as_str() {
            Some(name) => Some(catalog["profiles"].get(name)?),
            None => None,
        };
        let status = entry["status"].as_str().unwrap_or_default();
        let new_badge = entry["releasedAt"]
            .as_str()
            .and_then(parse_date_ms)
            .is_some_and(|released| {
                status == "current"
                    && now_ms >= released
                    && now_ms - released < MODEL_NEW_BADGE_DURATION_MS
            });
        let mut model = Map::new();
        model.insert("slug".into(), entry["slug"].clone());
        model.insert("name".into(), entry["name"].clone());
        for key in ["shortName", "subProvider", "aliases"] {
            if let Some(v) = entry.get(key) {
                model.insert(key.into(), v.clone());
            }
        }
        if new_badge {
            model.insert("badge".into(), "new".into());
        }
        model.insert("isCustom".into(), false.into());
        if default_chat.is_some() && entry["slug"].as_str() == default_chat {
            model.insert("isDefault".into(), true.into());
        }
        if status == "legacy" {
            model.insert("isLegacy".into(), true.into());
        }
        model.insert(
            "capabilities".into(),
            profile
                .and_then(|p| p.get("capabilities"))
                .cloned()
                .unwrap_or(Value::Null),
        );
        models.push(model.into());
    }
    Some(models)
}

/// The catalog entry and profile of the Claude model `model` (slug or
/// alias).
fn claude_entry<'a>(manifest: &'a Value, model: &str) -> Option<(&'a Value, &'a Value)> {
    let catalog = &manifest["providers"]["claudeAgent"];
    let models = catalog["models"].as_array()?;
    let model = model.trim();
    let entry = models
        .iter()
        .find(|entry| entry["slug"] == model)
        .or_else(|| {
            models.iter().find(|entry| {
                entry["aliases"].as_array().is_some_and(|aliases| {
                    aliases
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|alias| alias.eq_ignore_ascii_case(model))
                })
            })
        })?;
    Some((entry, &catalog["profiles"][entry["profile"].as_str()?]))
}

/// Whether two model selections pick the same model with the same options
/// (`modelSelectionsEqual`): the options compare as sorted id and value pairs.
pub(crate) fn selections_equal(left: &Value, right: &Value) -> bool {
    let options = |selection: &Value| {
        let mut pairs: Vec<(String, String)> = selection["options"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|option| {
                (
                    option["id"].as_str().unwrap_or_default().to_owned(),
                    option["value"].to_string(),
                )
            })
            .collect();
        pairs.sort();
        pairs
    };
    left["instanceId"] == right["instanceId"]
        && left["model"] == right["model"]
        && options(left) == options(right)
}

/// What the reference's compileClaudeModelSelection launches a Claude turn
/// with: the `--effort` level, if any, and the `--settings` it sets
/// (`fastMode` for models that offer it).
pub(crate) fn claude_launch(manifest: &Value, selection: &Value) -> (Option<String>, Value) {
    let option = |id: &str| {
        selection["options"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|option| option["id"] == id)
            .map(|option| option["value"].clone())
    };
    let raw = option("effort").and_then(|v| v.as_str().map(|s| s.trim().to_owned()));
    let Some((_, profile)) =
        claude_entry(manifest, selection["model"].as_str().unwrap_or_default())
    else {
        // A model outside the catalog takes a known effort level as is.
        let effort =
            raw.filter(|e| ["low", "medium", "high", "xhigh", "max"].contains(&e.as_str()));
        return (effort, json!({}));
    };
    let capabilities = with_ultracode_toggle(&profile["capabilities"]);
    let descriptors = capabilities["optionDescriptors"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let effort_descriptor = descriptors.iter().find(|d| d["id"] == "effort");
    let effort = effort_descriptor.and_then(|descriptor| {
        let options = descriptor["options"].as_array()?;
        let valid = |id: &str| options.iter().any(|option| option["id"] == id);
        raw.clone().filter(|raw| valid(raw)).or_else(|| {
            descriptor["currentValue"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| {
                    options
                        .iter()
                        .find(|option| option["isDefault"] == true)
                        .and_then(|option| option["id"].as_str())
                        .map(str::to_owned)
                })
        })
    });
    // The catalog maps some levels to Claude Code's own; null means the
    // level goes in the prompt instead.
    let effort_map = &profile["adapter"]["claudeCode"]["effortMap"];
    let effort = effort.and_then(|effort| match effort_map.get(&effort) {
        Some(Value::String(mapped)) => Some(mapped.clone()),
        Some(_) => None,
        None => Some(effort),
    });
    let mut settings = Map::new();
    if descriptors
        .iter()
        .any(|d| d["id"] == "fastMode" && d["type"] == "boolean")
    {
        let fast = option("fastMode")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        settings.insert("fastMode".into(), json!(fast));
    }
    (effort, Value::Object(settings))
}

/// The reference's resolveClaudeCatalogContextWindowTokens: the context
/// window of the Claude model `selection` names (by slug or alias), from its
/// profile's fixed window or the window its `contextWindow` option picks.
pub(crate) fn claude_context_window(manifest: &Value, selection: &Value) -> Option<u64> {
    let model = selection["model"].as_str()?.trim();
    let catalog = &manifest["providers"]["claudeAgent"];
    let models = catalog["models"].as_array()?;
    let entry = models
        .iter()
        .find(|entry| entry["slug"] == model)
        .or_else(|| {
            models.iter().find(|entry| {
                entry["aliases"].as_array().is_some_and(|aliases| {
                    aliases
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|alias| alias.eq_ignore_ascii_case(model))
                })
            })
        })?;
    let profile = &catalog["profiles"][entry["profile"].as_str()?];
    let runtime = &profile["adapter"]["claudeCode"];
    if let Some(fixed) = runtime["fixedContextWindowTokens"]
        .as_u64()
        .filter(|n| *n > 0)
    {
        return Some(fixed);
    }
    let windows = runtime["contextWindowTokens"].as_object()?;
    let descriptor = profile["capabilities"]["optionDescriptors"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|descriptor| descriptor["id"] == "contextWindow");
    let chosen = selection["options"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|option| option["id"] == "contextWindow")
        .and_then(|option| option["value"].as_str())
        .filter(|value| windows.contains_key(*value))
        .or_else(|| {
            let descriptor = descriptor?;
            descriptor["currentValue"].as_str().or_else(|| {
                descriptor["options"]
                    .as_array()?
                    .iter()
                    .find(|option| option["isDefault"] == true)
                    .and_then(|option| option["id"].as_str())
            })
        })?;
    windows.get(chosen)?.as_u64()
}

/// `withUltracodeToggle`: the manifest keeps Ultracode as an effort level;
/// servers present it as a separate toggle beside the effort select.
pub(crate) fn with_ultracode_toggle(capabilities: &Value) -> Value {
    let Some(descriptors) = capabilities["optionDescriptors"].as_array() else {
        return capabilities.clone();
    };
    let Some(index) = descriptors.iter().position(|d| {
        d["id"] == "effort"
            && d["type"] == "select"
            && d["options"]
                .as_array()
                .is_some_and(|o| o.iter().any(|o| o["id"] == "ultracode"))
    }) else {
        return capabilities.clone();
    };
    let effort = &descriptors[index];
    let options = effort["options"].as_array().cloned().unwrap_or_default();
    let default_id = effort["currentValue"].as_str().or_else(|| {
        options
            .iter()
            .find(|o| o["isDefault"].as_bool().unwrap_or(false))
            .and_then(|o| o["id"].as_str())
    });
    let ultracode_by_default = default_id == Some("ultracode");
    let has_xhigh = options.iter().any(|o| o["id"] == "xhigh");
    let mut next = Vec::new();
    for option in options {
        let mut option = option.as_object().cloned().unwrap_or_default();
        let is_default = option.shift_remove("isDefault");
        let truthy = is_default
            .as_ref()
            .is_some_and(|v| v.as_bool() == Some(true));
        if option["id"] == "ultracode" {
            if !has_xhigh {
                let mut xhigh = json!({"id":"xhigh","label":"Extra High"});
                if truthy {
                    xhigh["isDefault"] = is_default.unwrap();
                }
                next.push(xhigh);
            }
            continue;
        }
        if ultracode_by_default && option["id"] == "xhigh" {
            option.insert("isDefault".into(), true.into());
        } else if truthy && !ultracode_by_default {
            option.insert("isDefault".into(), is_default.unwrap());
        }
        next.push(option.into());
    }
    let mut effort = effort.clone();
    if effort["currentValue"] == "ultracode" {
        effort["currentValue"] = "xhigh".into();
    }
    effort["options"] = next.into();
    let mut toggle = json!({"id":"ultracode","label":"Ultracode","type":"boolean"});
    if ultracode_by_default {
        toggle["currentValue"] = true.into();
    }
    let mut descriptors = descriptors.clone();
    descriptors.splice(index..=index, [effort, toggle]);
    json!({"optionDescriptors": descriptors})
}

/// `resolveClaudeModelCatalog`: Claude's built-in models from `manifest`,
/// falling back to the bundled manifest when it has no Claude catalog.
pub(crate) fn claude_models(manifest: &Value, now_ms: i64) -> Vec<Value> {
    let models = provider_models(manifest, "claudeAgent", now_ms)
        .or_else(|| provider_models(&BUNDLED, "claudeAgent", now_ms))
        .unwrap_or_default();
    models
        .into_iter()
        .map(|mut model| {
            if !model["capabilities"].is_null() {
                model["capabilities"] = with_ultracode_toggle(&model["capabilities"]);
            }
            model
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn selections_are_equal_whatever_the_order_of_their_options() {
        let a = json!({"instanceId": "claudeAgent", "model": "claude-opus-5-5",
            "options": [{"id": "effort", "value": "high"}, {"id": "fastMode", "value": true}]});
        let b = json!({"instanceId": "claudeAgent", "model": "claude-opus-5-5",
            "options": [{"id": "fastMode", "value": true}, {"id": "effort", "value": "high"}]});
        assert!(selections_equal(&a, &b));
        let other_effort = json!({"instanceId": "claudeAgent", "model": "claude-opus-5-5",
            "options": [{"id": "effort", "value": "low"}, {"id": "fastMode", "value": true}]});
        assert!(!selections_equal(&a, &other_effort));
        let no_options = json!({"instanceId": "claudeAgent", "model": "claude-opus-5-5"});
        let empty_options =
            json!({"instanceId": "claudeAgent", "model": "claude-opus-5-5", "options": []});
        assert!(selections_equal(&no_options, &empty_options));
        assert!(!selections_equal(
            &no_options,
            &json!({"instanceId": "codex", "model": "claude-opus-5-5"})
        ));
    }

    use super::*;

    fn fixture(updated_at: &str, fast_mode: bool) -> Value {
        let mut descriptors = vec![
            json!({"type":"select","id":"effort","label":"Reasoning","extra":1,"options":[
            {"id":"low","label":"Low"},
            {"id":"high","label":"High","isDefault":true},
            {"id":"ultracode","label":"Ultracode"}]}),
        ];
        if fast_mode {
            descriptors.push(json!({"id":"fastMode","label":"Fast Mode","type":"boolean"}));
        }
        json!({
            "version": 1,
            "updatedAt": updated_at,
            "currentModels": {"claudeAgent": ["claude-a"]},
            "providers": {"claudeAgent": {
                "defaults": {"chat": "claude-a"},
                "profiles": {"p": {"capabilities": {"optionDescriptors": descriptors},
                                   "adapter": {"claudeCode": {"effortMap": {"low": null}}}}},
                "models": [
                    {"slug":"claude-a","name":"Claude A","aliases":["a"],"status":"current",
                     "releasedAt":"2026-11-18","profile":"p",
                     "adapter":{"claudeCode":{"minVersion":"2.1.0"}}},
                    {"slug":"claude-old","name":"Claude Old","status":"legacy"}
                ]
            }}
        })
    }

    const NOV_20: i64 = 1_795_132_800_000; // 2026-11-20T00:00:00Z

    #[test]
    fn decodes_and_transforms_claude_models() {
        let manifest = decode(&fixture("2026-11-20T00:00:00Z", true)).unwrap();
        let models = claude_models(&manifest, NOV_20);
        assert_eq!(
            Value::from(models),
            json!([
                {"slug":"claude-a","name":"Claude A","aliases":["a"],"badge":"new","isCustom":false,"isDefault":true,
                 "capabilities":{"optionDescriptors":[
                    {"id":"effort","label":"Reasoning","type":"select","options":[
                        {"id":"low","label":"Low"},{"id":"high","label":"High","isDefault":true},
                        {"id":"xhigh","label":"Extra High"}]},
                    {"id":"ultracode","label":"Ultracode","type":"boolean"},
                    {"id":"fastMode","label":"Fast Mode","type":"boolean"}]}},
                {"slug":"claude-old","name":"Claude Old","isCustom":false,"isLegacy":true,"capabilities":null}
            ])
        );
        // Descriptor keys follow the contract's order, not the file's.
        let text =
            serde_json::to_string(&manifest["providers"]["claudeAgent"]["profiles"]["p"]).unwrap();
        assert!(text.contains(r#"{"id":"effort","label":"Reasoning","type":"select","options""#));
        // The badge lapses after a week.
        let later = claude_models(&manifest, NOV_20 + 7 * 24 * 3600 * 1000);
        assert!(later[0].get("badge").is_none());
    }

    #[test]
    fn ultracode_default_moves_to_xhigh() {
        let caps = json!({"optionDescriptors":[{"id":"effort","label":"R","type":"select","currentValue":"ultracode",
            "options":[{"id":"xhigh","label":"Extra High"},{"id":"ultracode","label":"U","isDefault":true}]}]});
        assert_eq!(
            with_ultracode_toggle(&caps),
            json!({"optionDescriptors":[
                {"id":"effort","label":"R","type":"select","currentValue":"xhigh","options":[{"id":"xhigh","label":"Extra High","isDefault":true}]},
                {"id":"ultracode","label":"Ultracode","type":"boolean","currentValue":true}]})
        );
    }

    #[test]
    fn rejects_invalid_manifests() {
        let mut bad = fixture("2026-11-20T00:00:00Z", false);
        bad["providers"]["claudeAgent"]["models"][0]["profile"] = "missing".into();
        assert!(decode(&bad).is_none());
        let mut bad = fixture("2026-11-20T00:00:00Z", false);
        bad["providers"]["claudeAgent"]["models"][0]["adapter"]["claudeCode"]
            ["maxVersionExclusive"] = "2.0.0".into();
        assert!(decode(&bad).is_none());
        let mut bad = fixture("2026-11-20T00:00:00Z", false);
        bad["version"] = 2.into();
        assert!(decode(&bad).is_none());
    }

    /// The bundled manifest yields the Claude list the reference's pending
    /// provider reports, as recorded in config-defaults.json.
    #[test]
    fn bundled_claude_models_match_reference_defaults() {
        let defaults = &crate::server_config::DEFAULTS["providers"]["claudeAgent"]["models"];
        let expected: Vec<Value> = defaults
            .as_array()
            .unwrap()
            .iter()
            .map(|m| {
                let mut m = m.clone();
                m.as_object_mut().unwrap().shift_remove("badge");
                m
            })
            .collect();
        // Far enough from any release date that no badge applies.
        let models = claude_models(&BUNDLED, 4_000_000_000_000);
        assert_eq!(
            serde_json::to_string(&models).unwrap(),
            serde_json::to_string(&expected).unwrap()
        );
    }
}
