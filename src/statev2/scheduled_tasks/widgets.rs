//! Home Screen widgets share the orchestration database with the desktop server.
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

fn error(message: impl Into<String>, id: Option<&str>) -> Value {
    let mut e = json!({"_tag":"HomeWidgetError","message":message.into()});
    if let Some(id) = id {
        e["widgetId"] = json!(id);
    }
    e
}

fn list(db: &Connection) -> Result<Value, Value> {
    let read = |_| error("Could not read Home Screen widgets.", None);
    let mut statement = db
        .prepare(
            "SELECT widget_id,title,elements_json,thread_id,created_at,updated_at
         FROM home_widgets ORDER BY updated_at DESC",
        )
        .map_err(read)?;
    let rows = statement
        .query_map([], |row| {
            let mut widget = json!({
                "id": row.get::<_,String>(0)?,
                "title": row.get::<_,String>(1)?,
                "createdAt": row.get::<_,String>(4)?,
                "updatedAt": row.get::<_,String>(5)?,
            });
            if let Some(thread) = row.get::<_, Option<String>>(3)? {
                widget["threadId"] = json!(thread);
            }
            Ok((widget, row.get::<_, String>(2)?))
        })
        .map_err(read)?;
    let mut widgets = vec![];
    for row in rows {
        let (mut w, elements) = row.map_err(read)?;
        w["elements"] = serde_json::from_str(&elements)
            .map_err(|_| error("Stored Home Screen widgets are unreadable.", None))?;
        widgets.push(w);
    }
    Ok(json!({"widgets":widgets}))
}

fn apply(elements: &mut [Value], input: &Value) -> usize {
    let mut applied = 0;
    for (index, element) in elements.iter_mut().enumerate() {
        if element["type"] == "counter" {
            if let Some(edit) = input["counters"]
                .as_array()
                .into_iter()
                .flatten()
                .rev()
                .find(|e| e["element"] == index && e["label"] == element["label"])
            {
                element["value"] = edit["value"].clone();
                applied += 1;
            }
        } else if element["type"] == "list" && element["toggleable"] == true {
            for (i, item) in element["items"]
                .as_array_mut()
                .into_iter()
                .flatten()
                .enumerate()
            {
                if let Some(edit) = input["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .rev()
                    .find(|e| e["element"] == index && e["item"] == i && e["text"] == item["text"])
                {
                    item["done"] = edit["done"].clone();
                    applied += 1;
                }
            }
        }
    }
    applied
}

fn version(previous: Option<&str>) -> String {
    let now = time::OffsetDateTime::now_utc();
    let next = previous
        .and_then(|s| {
            time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok()
        })
        .and_then(|at| at.checked_add(time::Duration::milliseconds(1)));
    crate::statev2::iso(next.unwrap_or(now).max(now))
}

impl super::Database {
    pub(crate) fn widgets(
        &mut self,
        method: &str,
        input: &Value,
        thread: Option<&str>,
    ) -> Result<Value, Value> {
        let id = input["id"].as_str().map(str::trim);
        let fail = |_| error("Could not save the Home Screen widget.", None);
        match method {
            "list" => list(&self.conn),
            "delete" => {
                let id = id.unwrap_or_default();
                if self
                    .conn
                    .execute("DELETE FROM home_widgets WHERE widget_id=?", [id])
                    .map_err(|_| error("Could not delete the Home Screen widget.", Some(id)))?
                    == 0
                {
                    return Err(error(
                        format!("No Home Screen widget has id {id}."),
                        Some(id),
                    ));
                }
                Ok(json!({"id":id}))
            }
            "edit" => {
                let failed = || error("Could not save the widget's changes.", id);
                let save = |_| failed();
                let tx = self
                    .conn
                    .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                    .map_err(save)?;
                let row = tx
                    .query_row(
                        "SELECT elements_json,updated_at FROM home_widgets WHERE widget_id=?",
                        [id],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                    )
                    .optional()
                    .map_err(save)?;
                let Some((elements, previous)) = row else {
                    return Ok(json!({"applied":0}));
                };
                let mut elements: Vec<Value> =
                    serde_json::from_str(&elements).map_err(|_| failed())?;
                let applied = apply(&mut elements, input);
                if applied == 0 {
                    return Ok(json!({"applied":0}));
                }
                let updated = version(Some(&previous));
                tx.execute(
                    "UPDATE home_widgets SET elements_json=?,updated_at=? WHERE widget_id=?",
                    params![json!(elements).to_string(), updated, id],
                )
                .map_err(save)?;
                tx.commit().map_err(save)?;
                Ok(json!({"applied":applied,"updatedAt":updated}))
            }
            "set" => {
                let tx = self
                    .conn
                    .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                    .map_err(fail)?;
                let old = tx
                    .query_row(
                        "SELECT thread_id,updated_at FROM home_widgets WHERE widget_id=?",
                        [id],
                        |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?)),
                    )
                    .optional()
                    .map_err(fail)?;
                let thread = thread.or_else(|| old.as_ref()?.0.as_deref());
                let elements = &input["elements"];
                if thread.is_none() && elements.as_array().is_some_and(|a| a.iter().any(prompt)) {
                    return Err(error("A prompt button sends to the thread that set the widget. Set it from a thread, or use another action.",None));
                }
                let updated = version(old.as_ref().map(|row| row.1.as_str()));
                let title = input["title"].as_str().unwrap_or_default().trim();
                let id = if let Some(id) = id {
                    if old.is_none() {
                        return Err(error(
                            format!("No Home Screen widget has id {id}. Call t3_widget_list."),
                            Some(id),
                        ));
                    }
                    tx.execute(
                        "UPDATE home_widgets SET title=?,elements_json=?,thread_id=?,updated_at=?
                         WHERE widget_id=?",
                        params![title, elements.to_string(), thread, updated, id],
                    )
                    .map_err(fail)?;
                    id.to_owned()
                } else {
                    if tx
                        .query_row("SELECT count(*) FROM home_widgets", [], |r| {
                            r.get::<_, i64>(0)
                        })
                        .map_err(fail)?
                        >= 50
                    {
                        return Err(error(
                            "There are already 50 Home Screen widgets. Update or delete one.",
                            None,
                        ));
                    }
                    let id = format!("home-widget:{}", uuid::Uuid::new_v4());
                    tx.execute(
                        "INSERT INTO home_widgets(widget_id,title,elements_json,thread_id,created_at,updated_at)
                         VALUES(?,?,?,?,?5,?5)",
                        params![id,title,elements.to_string(),thread,updated],
                    ).map_err(fail)?;
                    id
                };
                let widget = list(&tx)?["widgets"]
                    .as_array_mut()
                    .and_then(|rows| rows.iter_mut().find(|w| w["id"] == id).map(Value::take))
                    .ok_or_else(|| error("The saved Home Screen widget disappeared.", Some(&id)))?;
                tx.commit().map_err(fail)?;
                Ok(
                    json!({"widget":widget,"placement":"Saved. On their phone, the user long-presses the Home Screen, adds the T3 Code widget, and picks this one by title. It updates when the T3 Code app syncs."}),
                )
            }
            _ => Err(error("Invalid widget operation.", id)),
        }
    }
}
fn prompt(e: &Value) -> bool {
    (e["type"] == "button" && e["action"]["type"] == "prompt")
        || (e["type"] == "row"
            && e["items"]
                .as_array()
                .is_some_and(|items| items.iter().any(prompt)))
}
