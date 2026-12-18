//! A stored review guide, for `pullRequests.reviewGuide` and the
//! `read_pull_request_guide` tool, as the reference's
//! `PullRequestReviewGuideService.get` and `PullRequestReviewGuideRepository`
//! read them. Guides are kept in the shared database's
//! `pull_request_review_guides` table under the pull request's host,
//! repository and number. Reading never starts a run: it reports the stored
//! guide and the server's live in-memory run.
mod checkout;
pub(crate) mod generate;
mod normalize;
pub(crate) mod runs;

use super::{error, read as read_pull_request};
use crate::repository_key::{own_repository_keys, sync_key, Key};
use crate::settings::schema::trim;
use crate::{provider_rpc, AppState};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Map, Value};
use std::path::Path;

const OP: &str = "reviewGuide";
const HOST_UNKNOWN: &str = "Could not identify this pull request's host.";
const READ_FAILED: &str = "Could not read the stored review guide.";

fn open(database: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    // rusqlite opens with a 5000 ms busy timeout; keeping it explicit matches
    // the other statev2 connections and lets this read wait beside the server's
    // writer.
    connection.busy_timeout(std::time::Duration::from_millis(5000))?;
    Ok(connection)
}

fn stored(database: &Path, key: &Key) -> Result<Option<Value>, ()> {
    let connection = open(database).map_err(|_| ())?;
    let guide: Option<String> = connection
        .query_row(
            "SELECT guide_json FROM pull_request_review_guides
             WHERE host = ?1 AND repository = ?2 AND number = ?3",
            params![key.host, key.repository, key.number as i64],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| ())?;
    match guide {
        None => Ok(None),
        Some(text) => {
            let value: Value = serde_json::from_str(&text).map_err(|_| ())?;
            decode_guide(&value).map(Some).ok_or(())
        }
    }
}

/// `PullRequestReviewGuide` from `pullRequestReviewGuide.ts`, decoded as the
/// reference's repository decodes `guide_json`: required fields with their
/// closed unions and types, trimmed contract strings, ModelSelection's
/// `provider` fallback and legacy option map. Unknown keys are dropped.
fn decode_guide(value: &Value) -> Option<Value> {
    let guide = value.as_object()?;
    let stops = guide
        .get("stops")?
        .as_array()?
        .iter()
        .map(decode_stop)
        .collect::<Option<Vec<_>>>()?;
    Some(json!({
        "headSha": trimmed_non_blank(guide.get("headSha")?)?,
        "generatedAt": string(guide.get("generatedAt")?)?,
        "modelSelection": decode_model_selection(guide.get("modelSelection")?)?,
        "stops": stops,
    }))
}

fn decode_stop(value: &Value) -> Option<Value> {
    let stop = value.as_object()?;
    let attention = match stop.get("attention")? {
        Value::Null => Value::Null,
        value => decode_attention(value)?,
    };
    let excerpts = stop
        .get("excerpts")?
        .as_array()?
        .iter()
        .map(decode_excerpt)
        .collect::<Option<Vec<_>>>()?;
    let files = stop
        .get("files")?
        .as_array()?
        .iter()
        .map(|file| {
            let file = file.as_object()?;
            let mut out = Map::new();
            out.insert("path".into(), json!(non_empty_string(file.get("path")?)?));
            if let Some(note) = file.get("note") {
                out.insert("note".into(), json!(string(note)?));
            }
            Some(Value::Object(out))
        })
        .collect::<Option<Vec<_>>>()?;
    let notes = stop
        .get("notes")?
        .as_array()?
        .iter()
        .map(decode_note)
        .collect::<Option<Vec<_>>>()?;
    let questions = stop
        .get("questions")?
        .as_array()?
        .iter()
        .map(|question| Some(json!(trimmed_non_blank(question)?)))
        .collect::<Option<Vec<_>>>()?;
    Some(json!({
        "title": trimmed_non_blank(stop.get("title")?)?,
        "summary": string(stop.get("summary")?)?,
        "attention": attention,
        "excerpts": excerpts,
        "files": files,
        "notes": notes,
        "questions": questions,
    }))
}

fn decode_attention(value: &Value) -> Option<Value> {
    let attention = value.as_object()?;
    let kind = attention.get("kind")?.as_str()?;
    if !matches!(
        kind,
        "tradeoff" | "contract" | "product" | "risk" | "accessibility"
    ) {
        return None;
    }
    Some(json!({
        "kind": kind,
        "note": trimmed_non_blank(attention.get("note")?)?,
    }))
}

fn decode_excerpt(value: &Value) -> Option<Value> {
    let excerpt = value.as_object()?;
    let side = excerpt.get("side")?.as_str()?;
    if !matches!(side, "new" | "old") {
        return None;
    }
    Some(json!({
        "path": non_empty_string(excerpt.get("path")?)?,
        "side": side,
        "start": positive_int(excerpt.get("start")?)?,
        "end": positive_int(excerpt.get("end")?)?,
        "caption": string(excerpt.get("caption")?)?,
    }))
}

fn decode_note(value: &Value) -> Option<Value> {
    let note = value.as_object()?;
    Some(json!({
        "path": non_empty_string(note.get("path")?)?,
        "line": positive_int(note.get("line")?)?,
        "title": trimmed_non_blank(note.get("title")?)?,
        "body": string(note.get("body")?)?,
    }))
}

fn decode_model_selection(value: &Value) -> Option<Value> {
    let selection = value.as_object()?;
    let instance_id = match selection.get("instanceId") {
        Some(instance_id) => provider_instance_id(instance_id)?,
        None => provider_instance_id(selection.get("provider")?)?,
    };
    let mut out = Map::new();
    out.insert("instanceId".into(), json!(instance_id));
    out.insert(
        "model".into(),
        json!(trimmed_non_blank(selection.get("model")?)?),
    );
    match selection.get("options") {
        None | Some(Value::Null) => {}
        Some(options) => {
            out.insert("options".into(), decode_option_selections(options)?);
        }
    }
    Some(Value::Object(out))
}

fn decode_option_selections(value: &Value) -> Option<Value> {
    match value {
        Value::Array(items) => {
            let selections = items
                .iter()
                .map(|item| {
                    let item = item.as_object()?;
                    let id = trimmed_non_blank(item.get("id")?)?;
                    let value = match item.get("value")? {
                        Value::Bool(flag) => Value::Bool(*flag),
                        value => Value::String(trimmed_non_blank(value)?.to_owned()),
                    };
                    Some(json!({"id": id, "value": value}))
                })
                .collect::<Option<Vec<_>>>()?;
            Some(Value::Array(selections))
        }
        // `ProviderOptionSelectionsFromLegacyObject` coerces a map to the
        // selections it can read, dropping entries it cannot.
        Value::Object(record) => {
            let mut selections = Vec::new();
            for (key, value) in record {
                let id = trim(key);
                if id.is_empty() {
                    continue;
                }
                match value {
                    Value::String(text) => {
                        let text = trim(text);
                        if !text.is_empty() {
                            selections.push(json!({"id": id, "value": text}));
                        }
                    }
                    Value::Bool(flag) => {
                        selections.push(json!({"id": id, "value": flag}));
                    }
                    _ => {}
                }
            }
            Some(Value::Array(selections))
        }
        _ => None,
    }
}

fn provider_instance_id(value: &Value) -> Option<&str> {
    let id = trim(value.as_str()?);
    (id.len() <= 64
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'))
    .then_some(id)
}

fn trimmed_non_blank(value: &Value) -> Option<&str> {
    let trimmed = trim(value.as_str()?);
    (!trimmed.is_empty()).then_some(trimmed)
}

fn non_empty_string(value: &Value) -> Option<&str> {
    value.as_str().filter(|text| !text.is_empty())
}

fn string(value: &Value) -> Option<&str> {
    value.as_str()
}

fn positive_int(value: &Value) -> Option<Value> {
    let number = value.as_number()?;
    let positive = match (number.as_i64(), number.as_u64(), number.as_f64()) {
        (Some(integer), _, _) => integer >= 1,
        (_, Some(integer), _) => integer >= 1,
        (_, _, Some(float)) => float >= 1.0 && float.fract() == 0.0,
        _ => false,
    };
    positive.then(|| value.clone())
}

/// True when the reference has no host and so names the project's own repository.
fn hostless(input: &Value) -> bool {
    input.get("host").is_none_or(|host| {
        host.is_null() || host.as_str().is_some_and(|host| host.trim().is_empty())
    })
}

/// The detail request keyed the same way as the guide, so host aliases and
/// repository spellings reach the read in their canonical form.
fn detail_request(input: &Value, key: &Key) -> Value {
    let mut request = input.clone();
    if let Some(object) = request.as_object_mut() {
        object.insert("host".into(), json!(key.host));
        object.insert("repository".into(), json!(key.repository));
    }
    request
}

/// `PullRequestReviewGuideService.get`: the pull request's current head as the
/// host reports it, the stored guide and the live in-memory run. The reference
/// validates the project, host and pull request here regardless of whether
/// guides are enabled.
pub(super) async fn read(
    state: &AppState,
    cli: &Path,
    input: &Value,
) -> crate::provider_rpc::Reply {
    let normalized = super::normalized_pull_request_ref(input)
        .map_err(|defect| super::schema_defect(&defect))?;
    let input = &normalized;
    let project = provider_rpc::project(state, input).await;
    let identity = project
        .as_ref()
        .and_then(|project| crate::repository_identity::resolve(&project.path));
    let Some(key) = project
        .as_ref()
        .and_then(|_| sync_key(input, identity.as_ref()))
    else {
        return Err(error(OP, HOST_UNKNOWN));
    };
    // A reference without a host names the project's own repository, as
    // `pullRequests.detail` requires; explicit hosts may name another repository.
    if hostless(input)
        && !own_repository_keys(identity.as_ref())
            .iter()
            .any(|own| own.host == key.host && own.repository == key.repository)
    {
        return Err(error(
            "resolveRepository",
            "The change request does not belong to the selected project.",
        ));
    }
    // `pullRequests.detail` validates the repository, host and number in the
    // reference's one spelling, and gives the head even when no guide is stored.
    let detail = Box::pin(read_pull_request(
        state,
        cli,
        "detail",
        &detail_request(input, &key),
    ))
    .await?;
    // Completion removes the run while writing its guide. Reading the run
    // before the stored guide after detail validation keeps a polling client
    // from seeing an old guide and no run at once. The SQLite read runs on the
    // blocking pool so it cannot stall an async worker.
    let run = state
        .pull_requests
        .guide_runs
        .run(&key)
        .unwrap_or(Value::Null);
    let database = state.paths.statev2_database();
    let guide_key = key.clone();
    let guide = tokio::task::spawn_blocking(move || stored(&database, &guide_key))
        .await
        .map_err(|_| error(OP, READ_FAILED))?
        .map_err(|_| error(OP, READ_FAILED))?;
    Ok(json!({
        "guide": guide.unwrap_or(Value::Null),
        "run": run,
        "currentHeadSha": detail.get("headSha").cloned().unwrap_or(Value::Null),
    }))
}

/// Entry point for `pullRequests.generateReviewGuide` on both native and MCP
/// routes: decode the `PullRequestRef` before the service uses it.
pub(crate) async fn generate_request(
    state: &std::sync::Arc<AppState>,
    input: &Value,
) -> crate::provider_rpc::Reply {
    let normalized = super::normalized_pull_request_ref(input)
        .map_err(|defect| super::schema_defect(&defect))?;
    generate::generate(state, &normalized).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Project;
    use std::path::PathBuf;

    fn guide_key(host: &str, repository: &str, number: u64) -> Key {
        Key {
            host: host.to_owned(),
            repository: repository.to_owned(),
            number,
        }
    }

    fn database() -> (tempfile::TempDir, PathBuf) {
        let home = tempfile::tempdir().unwrap();
        drop(crate::statev2::open(home.path()).unwrap());
        let database = home.path().join(crate::statev2::FILE_NAME);
        (home, database)
    }

    fn insert_guide(database: &Path, host: &str, repository: &str, number: u64, guide: &str) {
        Connection::open(database)
            .unwrap()
            .execute(
                "INSERT INTO pull_request_review_guides (host, repository, number, guide_json)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (host, repository, number) DO UPDATE SET guide_json = excluded.guide_json",
                params![host, repository, number as i64, guide],
            )
            .unwrap();
    }

    fn guide() -> Value {
        json!({
            "headSha":"0123456789abcdef0123456789abcdef01234567",
            "generatedAt":"2026-01-01T00:00:00.000Z",
            "modelSelection":{"instanceId":"codex","model":"gpt-6-luna"},
            "stops":[{
                "title":"Read the new parser",
                "summary":"The parser reads one token ahead.",
                "attention":{"kind":"risk","note":"Buffered input can outlive the stream."},
                "excerpts":[{"path":"src/parser.rs","side":"new","start":12,"end":18,"caption":"The lookahead."}],
                "files":[{"path":"src/parser.rs","note":"Start here."},{"path":"src/lib.rs"}],
                "notes":[{"path":"src/parser.rs","line":14,"title":"Why lookahead","body":"Callers already need the next token."}],
                "questions":["Does the lookahead drain on drop?"]
            }]
        })
    }

    #[test]
    fn keys_use_the_project_host_and_one_spelling() {
        let identity = json!({"canonicalKey":"github.com/acme/app","provider":"github"});
        assert_eq!(
            sync_key(
                &json!({"repository":" Acme/App ","number":7}),
                Some(&identity)
            ),
            Some(guide_key("github.com", "acme/app", 7))
        );
        assert_eq!(
            sync_key(
                &json!({"host":"GitHub.com","repository":"Acme/App","number":7}),
                Some(&identity)
            ),
            Some(guide_key("github.com", "acme/app", 7))
        );
        assert_eq!(
            sync_key(&json!({"repository":"Acme/App","number":7}), None),
            None
        );
        assert_eq!(
            sync_key(&json!({"repository":"Acme/App"}), Some(&identity)),
            None
        );
        assert_eq!(
            sync_key(&json!({"repository":"","number":7}), Some(&identity)),
            None
        );
    }

    #[test]
    fn keys_canonicalize_known_host_aliases_but_keep_hosts_apart() {
        assert_eq!(
            sync_key(
                &json!({"host":"ssh.bitbucket.org","repository":"Acme/App","number":7}),
                None
            ),
            Some(guide_key("bitbucket.org", "acme/app", 7))
        );
        assert_eq!(
            sync_key(
                &json!({"host":"altssh.bitbucket.org","repository":"Acme/App","number":7}),
                None
            ),
            Some(guide_key("bitbucket.org", "acme/app", 7))
        );
        assert_eq!(
            sync_key(
                &json!({"host":"altssh.gitlab.com","repository":"Group/Project","number":7}),
                None
            ),
            Some(guide_key("gitlab.com", "group/project", 7))
        );
        assert_eq!(
            sync_key(
                &json!({"host":"org.visualstudio.com","repository":"DefaultCollection/Project/_git/Web","number":7}),
                None
            ),
            Some(guide_key("dev.azure.com", "org/project/_git/web", 7))
        );
        assert_ne!(
            sync_key(
                &json!({"host":"github.com","repository":"acme/app","number":7}),
                None
            ),
            sync_key(
                &json!({"host":"gitlab.com","repository":"acme/app","number":7}),
                None
            )
        );
    }

    #[test]
    fn azure_bare_repositories_are_keyed_through_the_projects_identity() {
        let identity = json!({
            "canonicalKey":"dev.azure.com/acme/project/_git/web",
            "provider":"azure-devops",
            "displayName":"acme/project/_git/web",
            "name":"web"
        });
        assert_eq!(
            sync_key(&json!({"repository":"web","number":7}), Some(&identity)),
            Some(guide_key("dev.azure.com", "acme/project/_git/web", 7))
        );
        assert_eq!(
            sync_key(&json!({"repository":"other","number":7}), Some(&identity)),
            None
        );
        assert_eq!(
            sync_key(
                &json!({"host":"github.com","repository":"web","number":7}),
                Some(&identity)
            ),
            None
        );
        assert_eq!(
            sync_key(
                &json!({"host":"dev.azure.com","repository":"web","number":7}),
                Some(&identity)
            ),
            Some(guide_key("dev.azure.com", "acme/project/_git/web", 7))
        );
    }

    #[test]
    fn detail_requests_use_the_canonical_key_spelling() {
        let identity = json!({
            "canonicalKey":"bitbucket.org/acme/app",
            "provider":"bitbucket"
        });
        let input = json!({
            "projectId":"project-1",
            "host":"altssh.bitbucket.org",
            "repository":"Acme/App",
            "number":7,
            "expectedAccountId":"1"
        });
        let key = sync_key(&input, Some(&identity)).unwrap();
        assert_eq!(
            detail_request(&input, &key),
            json!({
                "projectId":"project-1",
                "host":"bitbucket.org",
                "repository":"acme/app",
                "number":7,
                "expectedAccountId":"1"
            })
        );
        let hostless = json!({"projectId":"project-1","repository":"Acme/App","number":7});
        let key = sync_key(&hostless, Some(&identity)).unwrap();
        assert_eq!(
            detail_request(&hostless, &key),
            json!({
                "projectId":"project-1",
                "host":"bitbucket.org",
                "repository":"acme/app",
                "number":7
            })
        );
        assert_eq!(
            detail_request(
                &json!({"projectId":"p","host":null,"repository":"A/B","number":1}),
                &Key {
                    host: "github.com".into(),
                    repository: "a/b".into(),
                    number: 1
                }
            )["host"],
            json!("github.com")
        );
    }

    #[test]
    fn guides_are_read_by_host_repository_and_number() {
        let (_home, database) = database();
        let stored_key = guide_key("github.com", "acme/app", 7);
        assert_eq!(stored(&database, &stored_key).unwrap(), None);
        let guide = json!({
            "headSha":"0123456789abcdef0123456789abcdef01234567",
            "generatedAt":"2026-01-01T00:00:00.000Z",
            "modelSelection":{"instanceId":"codex","model":"gpt-6-luna"},
            "stops":[]
        });
        insert_guide(&database, "github.com", "acme/app", 7, &guide.to_string());
        assert_eq!(stored(&database, &stored_key).unwrap(), Some(guide));
        assert_eq!(
            stored(&database, &guide_key("gitlab.com", "acme/app", 7)).unwrap(),
            None
        );
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/other", 7)).unwrap(),
            None
        );
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/app", 8)).unwrap(),
            None
        );
    }

    #[test]
    fn unreadable_guides_are_an_error() {
        let (_home, database) = database();
        insert_guide(&database, "github.com", "acme/app", 7, "not json");
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/app", 7)),
            Err(())
        );
        insert_guide(&database, "github.com", "acme/app", 8, "null");
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/app", 8)),
            Err(())
        );
    }

    #[test]
    fn stored_guides_decode_like_the_reference_contract() {
        let (_home, database) = database();
        let key = guide_key("github.com", "acme/app", 7);
        let full = guide();
        insert_guide(&database, "github.com", "acme/app", 7, &full.to_string());
        assert_eq!(stored(&database, &key), Ok(Some(full)));

        for (index, kind) in ["tradeoff", "contract", "product", "risk", "accessibility"]
            .into_iter()
            .enumerate()
        {
            let mut accepted = guide();
            accepted["stops"][0]["attention"] =
                json!({"kind":kind,"note":" Consider this. ","extra":true});
            insert_guide(
                &database,
                "github.com",
                "acme/app",
                8 + index as u64,
                &accepted.to_string(),
            );
            let decoded = stored(
                &database,
                &guide_key("github.com", "acme/app", 8 + index as u64),
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                decoded["stops"][0]["attention"],
                json!({"kind":kind,"note":"Consider this."})
            );
        }

        // `provider` stands in for `instanceId`, a legacy options object is
        // coerced to selections, trimmed strings decode trimmed, and unknown
        // keys are dropped.
        let source = json!({
            "headSha":" 0123456789abcdef0123456789abcdef01234567 ",
            "generatedAt":"not a date",
            "modelSelection":{
                "provider":"claudeAgent",
                "model":" claude-haiku-5-5 ",
                "options":{"effort":" high ","fast":true,"empty":"   ","count":3},
                "extra":true
            },
            "stops":[{
                "title":" Read this ",
                "summary":"",
                "attention":null,
                "excerpts":[],
                "files":[{"path":" ","note":"  "},{"path":"src/app.rs"}],
                "notes":[],
                "questions":[" Next? "],
                "extra":"dropped"
            }],
            "extra":"dropped"
        });
        insert_guide(&database, "github.com", "acme/app", 20, &source.to_string());
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/app", 20)),
            Ok(Some(json!({
                "headSha":"0123456789abcdef0123456789abcdef01234567",
                "generatedAt":"not a date",
                "modelSelection":{
                    "instanceId":"claudeAgent",
                    "model":"claude-haiku-5-5",
                    "options":[{"id":"effort","value":"high"},{"id":"fast","value":true}]
                },
                "stops":[{
                    "title":"Read this",
                    "summary":"",
                    "attention":null,
                    "excerpts":[],
                    "files":[{"path":" ","note":"  "},{"path":"src/app.rs"}],
                    "notes":[],
                    "questions":["Next?"]
                }]
            })))
        );

        // An explicit instanceId wins over provider, selection arrays decode,
        // and null options are omitted.
        let mut wire = guide();
        wire["modelSelection"] = json!({
            "instanceId":"codex",
            "provider":7,
            "model":"gpt-6-luna",
            "options":Value::Null
        });
        insert_guide(&database, "github.com", "acme/app", 21, &wire.to_string());
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/app", 21))
                .unwrap()
                .unwrap()["modelSelection"],
            json!({"instanceId":"codex","model":"gpt-6-luna"})
        );

        let mut selections = guide();
        selections["modelSelection"]["options"] = json!([
            {"id":" speed ","value":true},
            {"id":" effort ","value":" high "}
        ]);
        insert_guide(
            &database,
            "github.com",
            "acme/app",
            22,
            &selections.to_string(),
        );
        assert_eq!(
            stored(&database, &guide_key("github.com", "acme/app", 22))
                .unwrap()
                .unwrap()["modelSelection"]["options"],
            json!([
                {"id":"speed","value":true},
                {"id":"effort","value":"high"}
            ])
        );
    }

    #[test]
    fn malformed_guides_are_an_error() {
        let (_home, database) = database();
        let mut number = 100;
        let mut reject = |guide: Value| {
            insert_guide(
                &database,
                "github.com",
                "acme/app",
                number,
                &guide.to_string(),
            );
            assert_eq!(
                stored(&database, &guide_key("github.com", "acme/app", number)),
                Err(()),
                "accepted {guide}"
            );
            number += 1;
        };

        reject(json!([]));
        reject(json!({}));
        let mut missing = guide();
        missing.as_object_mut().unwrap().remove("headSha");
        reject(missing);
        let mut missing = guide();
        missing.as_object_mut().unwrap().remove("generatedAt");
        reject(missing);
        let mut missing = guide();
        missing.as_object_mut().unwrap().remove("modelSelection");
        reject(missing);
        let mut missing = guide();
        missing.as_object_mut().unwrap().remove("stops");
        reject(missing);

        for (field, value) in [
            ("headSha", json!("   ")),
            ("headSha", json!(7)),
            ("generatedAt", Value::Null),
            ("stops", json!({})),
            ("stops", json!(["not a stop"])),
        ] {
            let mut malformed = guide();
            malformed[field] = value;
            reject(malformed);
        }

        for model_selection in [
            json!({"instanceId":"codex"}),
            json!({"model":"gpt-6-luna"}),
            json!({"instanceId":"1codex","model":"gpt-6-luna"}),
            json!({"instanceId":"codex with space","model":"gpt-6-luna"}),
            json!({"instanceId":"codex","model":"  "}),
            json!({"instanceId":"a".repeat(65),"model":"gpt-6-luna"}),
            json!({"provider":"codex","model":"gpt-6-luna","options":"slow"}),
            json!({"provider":"codex","model":"gpt-6-luna","options":[{"id":" ","value":true}]}),
            json!({"provider":"codex","model":"gpt-6-luna","options":[{"id":"speed","value":1}]}),
            json!({"instanceId":null,"provider":"codex","model":"gpt-6-luna"}),
            json!({"provider":7,"model":"gpt-6-luna"}),
        ] {
            let mut malformed = guide();
            malformed["modelSelection"] = model_selection;
            reject(malformed);
        }

        let mutations: Vec<(&str, Value)> = vec![
            ("title", json!(" ")),
            ("summary", Value::Null),
            ("attention", json!({"kind":"bug","note":"x"})),
            ("attention", json!({"kind":"risk","note":" "})),
            ("attention", json!({"kind":"risk"})),
            (
                "excerpts",
                json!([{"path":"","side":"new","start":1,"end":1,"caption":""}]),
            ),
            (
                "excerpts",
                json!([{"path":"a.rs","side":"both","start":1,"end":1,"caption":""}]),
            ),
            (
                "excerpts",
                json!([{"path":"a.rs","side":"new","start":0,"end":1,"caption":""}]),
            ),
            (
                "excerpts",
                json!([{"path":"a.rs","side":"new","start":1,"end":1.5,"caption":""}]),
            ),
            (
                "excerpts",
                json!([{"path":"a.rs","side":"new","start":1,"end":1}]),
            ),
            ("files", json!([{"path":""}])),
            ("files", json!([{"path":"a.rs","note":null}])),
            ("files", json!([{"path":"a.rs","note":7}])),
            (
                "notes",
                json!([{"path":"a.rs","line":0,"title":"t","body":""}]),
            ),
            (
                "notes",
                json!([{"path":"a.rs","line":1,"title":"","body":""}]),
            ),
            ("notes", json!([{"path":"a.rs","line":1,"title":"t"}])),
            ("questions", json!([" "])),
            ("questions", json!([7])),
        ];
        for (field, value) in mutations {
            let mut malformed = guide();
            malformed["stops"][0][field] = value;
            reject(malformed);
        }
        let mut missing = guide();
        missing["stops"][0]
            .as_object_mut()
            .unwrap()
            .remove("attention");
        reject(missing);
    }

    #[test]
    fn guide_connections_wait_for_locks_and_only_read() {
        let (_home, database) = database();
        let connection = open(&database).unwrap();
        let timeout: i64 = connection
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout, 5000);
        assert!(connection
            .execute(
                "INSERT INTO pull_request_review_guides (host, repository, number, guide_json)
                 VALUES ('github.com', 'acme/app', 7, '{}')",
                [],
            )
            .is_err());
    }

    #[cfg(unix)]
    async fn github_state(root: &Path, fake: &Path) -> std::sync::Arc<AppState> {
        let state = AppState::new(root, vec![]).await.unwrap();
        let repo = root.join("repo");
        assert!(tokio::process::Command::new("git")
            .args(["init", "--quiet"])
            .arg(&repo)
            .status()
            .await
            .unwrap()
            .success());
        assert!(tokio::process::Command::new("git")
            .current_dir(&repo)
            .args(["remote", "add", "origin", "git@github.com:example/proj.git"])
            .status()
            .await
            .unwrap()
            .success());
        state.store.write().await.projects.insert(
            "project-1".into(),
            Project {
                id: "project-1".into(),
                path: repo.to_str().unwrap().into(),
                name: "Example".into(),
                created_at: 1,
            },
        );
        state.issues.lock().await.gh = fake.to_path_buf();
        state
    }

    #[cfg(unix)]
    async fn fake_github(root: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let fake = root.join("gh-fixture");
        tokio::fs::write(
            &fake,
            r#"#!/bin/sh
set -eu
if [ "$1" = auth ]; then printf fixture-token; exit 0; fi
test "$1" = api && test "$2" = --hostname && test "$3" = github.com
for endpoint do :; done
case "$endpoint" in
  user) printf '%s' '{"id":72,"login":"demo"}' ;;
  graphql)
    cat >/dev/null
    printf '%s' '{"data":{"repository":{"mergeCommitAllowed":true,"squashMergeAllowed":true,"rebaseMergeAllowed":true,"autoMergeAllowed":false,"viewerPermission":"WRITE","pullRequest":{"state":"OPEN","headRefOid":"0123456789abcdef0123456789abcdef01234567","headRefName":"feature","baseRefName":"main","isCrossRepository":false,"headRepositoryOwner":{"login":"example"},"author":{"login":"demo"},"title":"A pull request","url":"https://github.com/example/proj/pull/7","isDraft":false,"mergeable":"MERGEABLE","additions":1,"deletions":0,"changedFiles":1,"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z","baseRef":{"compare":null},"labels":{"nodes":[]},"reviewRequests":{"nodes":[]}}}}}' ;;
  repos/example/proj/actions/runs*) printf '%s' '{"workflow_runs":[]}' ;;
  *) exit 1 ;;
esac
"#,
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        fake
    }

    #[cfg(unix)]
    async fn pausing_fake_github(root: &Path) -> (PathBuf, PathBuf, PathBuf) {
        let fake = fake_github(root).await;
        let started = root.join("detail-started");
        let release = root.join("release-detail");
        let script = tokio::fs::read_to_string(&fake).await.unwrap();
        let pausing = script.replace(
            "  graphql)\n    cat >/dev/null\n",
            &format!(
                "  graphql)\n    cat >/dev/null\n    : > '{}'\n    i=0\n    while [ ! -f '{}' ] && [ \"$i\" -lt 1000 ]; do i=$((i+1)); sleep 0.01; done\n    test -f '{}'\n",
                started.display(),
                release.display(),
                release.display()
            ),
        );
        assert_ne!(script, pausing);
        tokio::fs::write(&fake, pausing).await.unwrap();
        (fake, started, release)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_guide_reads_the_run_before_the_stored_guide_after_validation() {
        let root = tempfile::tempdir().unwrap();
        let (fake, started, release) = pausing_fake_github(root.path()).await;
        let state = github_state(root.path(), &fake).await;
        let input = json!({
            "projectId":"project-1",
            "repository":"Example/Proj",
            "number":7
        });
        let key = guide_key("github.com", "example/proj", 7);
        let old_guide = json!({
            "headSha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "generatedAt":"2026-01-01T00:00:00.000Z",
            "modelSelection":{"instanceId":"codex","model":"gpt-6-luna"},
            "stops":[]
        });
        insert_guide(
            &state.paths.statev2_database(),
            "github.com",
            "example/proj",
            7,
            &old_guide.to_string(),
        );
        let head = "0123456789abcdef0123456789abcdef01234567";
        let token = match state.pull_requests.guide_runs.claim(&key, head) {
            super::runs::Claim::Started { token, .. } => token,
            other => panic!("expected a started run, got {other:?}"),
        };
        let new_guide = json!({
            "headSha":head,
            "generatedAt":"2026-01-02T00:00:00.000Z",
            "modelSelection":{"instanceId":"codex","model":"gpt-6-luna"},
            "stops":[]
        });

        let read_state = state.clone();
        let read_input = input.clone();
        let read = tokio::spawn(async move {
            crate::provider_rpc::dispatch(&read_state, "pullRequests.reviewGuide", &read_input)
                .await
                .unwrap()
                .unwrap()
        });
        let mut paused = false;
        for _ in 0..200 {
            if started.exists() {
                paused = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(paused, "the detail request did not pause");

        // The run completes while the host detail read is awaiting: the
        // completed guide and removed run must be read together.
        assert_eq!(
            state.pull_requests.guide_runs.complete(
                &key,
                token,
                &state.paths.statev2_database(),
                &new_guide,
            ),
            super::runs::Completion::Stored
        );
        tokio::fs::write(&release, b"1").await.unwrap();
        let result = read.await.unwrap();
        assert_eq!(result["guide"], new_guide);
        assert_eq!(result["guide"]["headSha"], head);
        assert_eq!(result["run"], Value::Null);
        assert_eq!(result["currentHeadSha"], head);
        drop(state);
        let _ = std::fs::remove_dir_all(root.path());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_guide_exposes_the_live_run() {
        let root = tempfile::tempdir().unwrap();
        let fake = fake_github(root.path()).await;
        let state = github_state(root.path(), &fake).await;
        let input = json!({
            "projectId":"project-1",
            "repository":"Example/Proj",
            "number":7
        });
        let key = guide_key("github.com", "example/proj", 7);
        let head = "0123456789abcdef0123456789abcdef01234567";
        let token = match state.pull_requests.guide_runs.claim(&key, head) {
            super::runs::Claim::Started { token, .. } => token,
            other => panic!("expected a started run, got {other:?}"),
        };
        let running = crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(running["run"]["_tag"], "Running");
        assert_eq!(running["run"]["headSha"], head);
        assert!(running["run"]["startedAt"].is_string());

        assert!(state
            .pull_requests
            .guide_runs
            .fail(&key, token, "The provider failed."));
        let failed = crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(failed["run"]["_tag"], "Failed");
        assert_eq!(failed["run"]["detail"], "The provider failed.");
        drop(state);
        let _ = std::fs::remove_dir_all(root.path());
    }

    #[tokio::test]
    async fn generate_review_guide_routes_through_native_rpc_and_mcp() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(root.path(), vec![]).await.unwrap();
        assert_eq!(
            state.settings.internal().unwrap()["reviewGuidesEnabled"],
            false
        );
        let input = json!({
            "projectId":"missing",
            "repository":"Example/Proj",
            "number":7
        });
        let detail = "Review guides are off. Turn them on in Settings → Source control & issues.";

        let native = crate::rpc::dispatch(&state, "pullRequests.generateReviewGuide", &input).await;
        let crate::rpc_protocol::Reply::Failure(failure) = native else {
            panic!("native generateReviewGuide did not fail: {native:?}");
        };
        assert_eq!(failure["_tag"], "Fail");
        assert_eq!(failure["error"]["_tag"], "PullRequestOperationError");
        assert_eq!(failure["error"]["operation"], "generateReviewGuide");
        assert_eq!(failure["error"]["detail"], detail);

        let mcp = <crate::AppState as crate::mcp_oauth::McpHost>::provider_dispatch(
            &state,
            "pullRequests.generateReviewGuide".into(),
            input,
        )
        .await
        .expect("generateReviewGuide is served by the MCP host");
        let error = mcp.expect_err("generateReviewGuide should report disabled guides");
        assert_eq!(error["_tag"], "PullRequestOperationError");
        assert_eq!(error["operation"], "generateReviewGuide");
        assert_eq!(error["detail"], detail);
        drop(state);
        let _ = std::fs::remove_dir_all(root.path());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_guide_serves_an_empty_or_stored_guide_and_validates_the_request() {
        let root = tempfile::tempdir().unwrap();
        let fake = fake_github(root.path()).await;
        let state = github_state(root.path(), &fake).await;
        assert_eq!(
            state.settings.internal().unwrap()["reviewGuidesEnabled"],
            false
        );
        let input = json!({
            "projectId":"project-1",
            "repository":"Example/Proj",
            "number":7
        });
        let empty = crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            empty,
            json!({
                "guide":null,
                "run":null,
                "currentHeadSha":"0123456789abcdef0123456789abcdef01234567"
            })
        );

        // A guide under another host or key is not served.
        let guide = json!({
            "headSha":"0123456789abcdef0123456789abcdef01234567",
            "generatedAt":"2026-01-01T00:00:00.000Z",
            "modelSelection":{"instanceId":"codex","model":"gpt-6-luna"},
            "stops":[{"title":"Read this","summary":"","attention":null,"excerpts":[],"files":[],"notes":[],"questions":[]}]
        });
        insert_guide(
            &state.paths.statev2_database(),
            "gitlab.com",
            "example/proj",
            7,
            &guide.to_string(),
        );
        let other_host = crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(other_host["guide"], Value::Null);

        insert_guide(
            &state.paths.statev2_database(),
            "github.com",
            "example/proj",
            7,
            &guide.to_string(),
        );
        let stored_guide =
            crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(stored_guide["guide"], guide);
        assert_eq!(stored_guide["run"], Value::Null);
        assert_eq!(
            stored_guide["currentHeadSha"],
            "0123456789abcdef0123456789abcdef01234567"
        );

        // A different pull request's number, another repository, another host
        // and a missing project are refused rather than read.
        let mut other_number = input.clone();
        other_number["number"] = json!(8);
        let wrong_number =
            crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &other_number)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(wrong_number["guide"], Value::Null);

        let mut other_repository = input.clone();
        other_repository["repository"] = json!("example/other");
        let wrong_repository =
            crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &other_repository)
                .await
                .unwrap()
                .unwrap_err();
        assert_eq!(wrong_repository["operation"], "resolveRepository");

        let mut other_host = input.clone();
        other_host["host"] = json!("gitlab.com");
        let wrong_host =
            crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &other_host)
                .await
                .unwrap()
                .unwrap_err();
        assert_eq!(wrong_host["_tag"], "PullRequestUnavailableError");

        let mut missing_project = input.clone();
        missing_project["projectId"] = json!("missing");
        let missing =
            crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &missing_project)
                .await
                .unwrap()
                .unwrap_err();
        assert_eq!(missing["operation"], "reviewGuide");
        assert_eq!(missing["detail"], HOST_UNKNOWN);
        drop(state);
        let _ = std::fs::remove_dir_all(root.path());
    }

    #[tokio::test]
    async fn review_guide_rpcs_validate_pull_request_ref_fields() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(root.path(), vec![]).await.unwrap();
        let methods = [
            "pullRequests.reviewGuide",
            "pullRequests.generateReviewGuide",
        ];
        let malformed = [
            (json!({}), "Missing key\n  at [\"projectId\"]"),
            (
                json!({"projectId":" ","repository":"acme/app","number":7}),
                "Expected a non-blank string\n  at [\"projectId\"]",
            ),
            (
                json!({"projectId":"missing","number":7}),
                "Missing key\n  at [\"repository\"]",
            ),
            (
                json!({"projectId":"missing","repository":" ","number":7}),
                "Expected a non-blank string\n  at [\"repository\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app"}),
                "Missing key\n  at [\"number\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":"7"}),
                "Expected number\n  at [\"number\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7.5}),
                "Expected an integer\n  at [\"number\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":0}),
                "Expected a value greater than or equal to 1\n  at [\"number\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7,"host":null}),
                "Expected string\n  at [\"host\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7,"host":" "}),
                "Expected a non-blank string\n  at [\"host\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7,"expectedAccountId":null}),
                "Expected string\n  at [\"expectedAccountId\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7,"expectedAccountId":" "}),
                "Expected a non-blank string\n  at [\"expectedAccountId\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7,"allowStale":null}),
                "Expected boolean\n  at [\"allowStale\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/app","number":7,"allowStale":"true"}),
                "Expected boolean\n  at [\"allowStale\"]",
            ),
        ];
        for (input, defect) in &malformed {
            for method in methods {
                let crate::rpc_protocol::Reply::Failure(failure) =
                    crate::rpc::dispatch(&state, method, input).await
                else {
                    panic!("native {method} accepted a malformed reference: {input}");
                };
                assert_eq!(failure["_tag"], "Die", "native {method}: {failure}");
                assert_eq!(failure["defect"], *defect, "native {method}: {failure}");

                let mcp = <crate::AppState as crate::mcp_oauth::McpHost>::provider_dispatch(
                    &state,
                    method.into(),
                    input.clone(),
                )
                .await
                .expect("the MCP host serves review-guide methods");
                let failure = mcp.expect_err("the MCP route accepted a malformed reference");
                assert_eq!(failure["_tag"], "Die", "MCP {method}: {failure}");
                assert_eq!(failure["defect"], *defect, "MCP {method}: {failure}");
            }
        }

        let valid = json!({
            "projectId":" missing ",
            "repository":" Example/Proj ",
            "host":" GitHub.com ",
            "number":7,
            "expectedAccountId":" 101 ",
            "allowStale":true
        });
        let normalized = super::super::normalized_pull_request_ref(&valid).unwrap();
        assert_eq!(normalized["projectId"], "missing");
        assert_eq!(normalized["repository"], "Example/Proj");
        assert_eq!(normalized["host"], "GitHub.com");
        assert_eq!(normalized["expectedAccountId"], "101");
        assert_eq!(normalized["allowStale"], true);

        for method in methods {
            let native = crate::rpc::dispatch(&state, method, &valid).await;
            let crate::rpc_protocol::Reply::Failure(failure) = native else {
                panic!("native {method} accepted the valid reference without its handler error");
            };
            let operation = if method == "pullRequests.generateReviewGuide" {
                "generateReviewGuide"
            } else {
                "reviewGuide"
            };
            assert_eq!(failure["error"]["operation"], operation);
            let expected = if method == "pullRequests.generateReviewGuide" {
                "Review guides are off. Turn them on in Settings → Source control & issues."
            } else {
                HOST_UNKNOWN
            };
            assert_eq!(failure["error"]["detail"], expected);

            let mcp = <crate::AppState as crate::mcp_oauth::McpHost>::provider_dispatch(
                &state,
                method.into(),
                valid.clone(),
            )
            .await
            .expect("the MCP host serves review-guide methods");
            let failure = mcp.expect_err("the MCP route accepted the valid reference");
            assert_eq!(failure["operation"], operation);
            assert_eq!(failure["detail"], expected);
        }
        drop(state);
        let _ = std::fs::remove_dir_all(root.path());
    }
}
