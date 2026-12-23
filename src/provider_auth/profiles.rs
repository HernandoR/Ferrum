//! Per-instance reconnect hints. Only email addresses are saved, never CLI credentials.
use super::{codex, SetupError};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub(super) struct Profiles(PathBuf);

fn method(email: &str) -> String {
    format!("chatgpt-profile:{}", hex::encode(Sha256::digest(email)))
}

impl Profiles {
    pub(super) fn new(root: &Path, id: &str, key: &str) -> Self {
        let name = hex::encode(Sha256::digest(format!("{id}\0{key}")));
        Self(root.join("codex-profiles").join(name))
    }

    fn read(&self) -> Vec<String> {
        std::fs::read(&self.0)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    fn save(&self, emails: &[String]) -> std::io::Result<()> {
        let dir = self.0.parent().unwrap();
        std::fs::create_dir_all(dir)?;
        let file = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(file.as_file(), emails)?;
        file.persist(&self.0)?;
        Ok(())
    }

    pub(super) fn methods(&self) -> Value {
        let mut methods = codex::methods();
        let emails = self.read();
        if let Some(email) = emails.first() {
            methods[0]["accountEmail"] = json!(email);
            methods.as_array_mut().unwrap().push(json!({"id":"chatgpt-change-account","name":"Use a different account","description":null,"type":"agent"}));
        }
        for email in emails {
            methods
                .as_array_mut()
                .unwrap()
                .push(json!({"id":method(&email),"accountEmail":email,
                "name":email,"canRemove":true,"description":null,"type":"agent"}));
        }
        methods
    }

    pub(super) fn selected(&self, id: &str) -> Result<Option<String>, SetupError> {
        match id {
            "chatgpt-change-account" => Ok(None),
            "chatgpt" => Ok(self.read().into_iter().next()),
            _ => self
                .read()
                .into_iter()
                .find(|email| method(email) == id)
                .map(Some)
                .ok_or_else(|| {
                    SetupError::new(
                        "start",
                        "This saved ChatGPT account is no longer available.",
                    )
                }),
        }
    }

    pub(super) fn remember(&self, email: &str) -> std::io::Result<()> {
        let mut emails = self.read();
        emails.retain(|e| e != email);
        emails.insert(0, email.to_owned());
        emails.truncate(29); // ProviderAuthState admits 32 methods, including the three built-ins.
        self.save(&emails)
    }

    pub(super) fn remove(&self, id: &str) -> Result<Value, SetupError> {
        let mut emails = self.read();
        let len = emails.len();
        emails.retain(|e| method(e) != id);
        if emails.len() == len || self.save(&emails).is_err() {
            return Err(SetupError::new(
                "removeMethod",
                "Could not remove this saved ChatGPT account.",
            ));
        }
        Ok(self.methods())
    }
}
