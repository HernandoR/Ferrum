//! Verification of incoming relay proofs. The local environment still signs its
//! replies with its own Ed25519 key. The relay pin is an SPKI public key and
//! selects the verification algorithm independently of the untrusted header.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ed25519_dalek::{pkcs8::DecodePublicKey, VerifyingKey};
use ml_dsa::{pkcs8::DecodePublicKey as _, MlDsa65, Verifier as _};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, path::Path};

pub(crate) const ALGORITHMS: [&str; 2] = ["EdDSA", "ML-DSA-65"];
const MANIFEST: &str = "cloud-mint-key-manifest.bin";

pub(crate) enum Key {
    Ed(VerifyingKey),
    Ml(Box<ml_dsa::VerifyingKey<MlDsa65>>),
}

impl Key {
    pub(crate) fn parse(pem: &str) -> Option<Self> {
        let pem = pem.replace("\\n", "\n");
        let text = pem.trim();
        if !text.starts_with("-----BEGIN PUBLIC KEY-----")
            || !text.ends_with("-----END PUBLIC KEY-----")
            || text.len() > 8192
        {
            return None;
        }
        let der = super::pem_body(text)?;
        if let Ok(key) = VerifyingKey::from_public_key_der(&der) {
            return (!key.is_weak()).then_some(Self::Ed(key));
        }
        let key = ml_dsa::VerifyingKey::<MlDsa65>::from_public_key_der(&der).ok()?;
        Some(Self::Ml(Box::new(key)))
    }

    // The reference uses the RFC 7638 thumbprint of the required JWK members.
    // Keep them in lexical order, including the AKP algorithm name.
    fn id(&self) -> String {
        let jwk = match self {
            Self::Ed(key) => {
                json!({"crv":"Ed25519","kty":"OKP","x":URL_SAFE_NO_PAD.encode(key.as_bytes())})
            }
            Self::Ml(key) => {
                json!({"alg":"ML-DSA-65","kty":"AKP","pub":URL_SAFE_NO_PAD.encode(key.encode())})
            }
        };
        URL_SAFE_NO_PAD.encode(Sha256::digest(jwk.to_string()))
    }

    fn verify(&self, alg: &str, data: &[u8], signature: &[u8]) -> Option<()> {
        match (self, alg) {
            (Self::Ed(key), "EdDSA") => {
                let sig = ed25519_dalek::Signature::from_slice(signature).ok()?;
                key.verify_strict(data, &sig).ok()
            }
            (Self::Ml(key), "ML-DSA-65") => {
                let sig = ml_dsa::Signature::<MlDsa65>::try_from(signature).ok()?;
                key.verify(data, &sig).ok()
            }
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct Manifest {
    root: String,
    generation: u64,
    keys: Vec<ListedKey>,
}

#[derive(Deserialize)]
struct ListedKey {
    alg: String,
    kid: String,
    jwk: Value,
}

impl ListedKey {
    fn import(&self) -> Option<Key> {
        let jwk = self.jwk.as_object()?;
        if jwk.get("kid").is_some_and(|v| v != &self.kid)
            || jwk.get("alg").is_some_and(|v| v != &self.alg)
            || jwk.contains_key("d")
            || jwk.contains_key("priv")
        {
            return None;
        }
        let bytes = |field: &str| URL_SAFE_NO_PAD.decode(jwk.get(field)?.as_str()?).ok();
        let key = match (self.alg.as_str(), jwk.get("kty")?.as_str()?) {
            ("EdDSA" | "Ed25519", "OKP") if jwk.get("crv")? == "Ed25519" => {
                let key = VerifyingKey::from_bytes(&bytes("x")?.try_into().ok()?).ok()?;
                if key.is_weak() {
                    return None;
                }
                Key::Ed(key)
            }
            ("ML-DSA-65", "AKP") => {
                let public = bytes("pub")?;
                let encoded =
                    ml_dsa::EncodedVerifyingKey::<MlDsa65>::try_from(public.as_slice()).ok()?;
                Key::Ml(Box::new(ml_dsa::VerifyingKey::decode(&encoded)))
            }
            _ => return None,
        };
        (key.id() == self.kid).then_some(key)
    }
}

/// Honor a rotation already stored by T3 Code. An unreadable set must not
/// restore the old pin. Only the trusted local store supplies key material.
/// A manual relay configuration has a separate pin and no manifest.
fn select_key(pem: &str, secrets: Option<&Path>, kid: Option<&str>) -> Option<Key> {
    if let Some(dir) = secrets {
        let file = dir.join(MANIFEST);
        let manifest: Option<Manifest> = match file.symlink_metadata() {
            Ok(metadata) if metadata.is_file() && metadata.len() <= 1024 * 1024 => {
                Some(serde_json::from_slice(&std::fs::read(&file).ok()?).ok()?)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            _ => return None,
        };
        // A relink writes its pin first. Do not verify an in-flight request
        // with a stale copy of the old pin after the manifest was cleared.
        let pinned =
            std::fs::read_to_string(dir.join(format!("{}.bin", super::CLOUD_MINT_PUBLIC_KEY)))
                .ok()?;
        if pinned != pem {
            return None;
        }
        if let Some(set) = manifest {
            if set.generation == 0 || !(1..=8).contains(&set.keys.len()) {
                return None;
            }
            if set.root == pinned {
                let kid = kid?;
                let mut ids = HashSet::new();
                let mut found = None;
                for listed in set.keys {
                    if listed.kid.is_empty() || !ids.insert(listed.kid.clone()) {
                        return None;
                    }
                    if matches!(listed.alg.as_str(), "Ed25519" | "EdDSA" | "ML-DSA-65") {
                        let key = listed.import()?;
                        if listed.kid == kid {
                            found = Some(key);
                        }
                    }
                }
                return found;
            }
        }
    }
    let key = Key::parse(pem)?;
    // Old relays did not send a key ID before rotation.
    kid.is_none_or(|id| id == key.id()).then_some(key)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    alg: String,
    typ: String,
    #[serde(default, deserialize_with = "present_id")]
    kid: Option<String>,
}

fn present_id<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

/// Verify the exact compact JWS before parsing claims. All proof types share
/// the reference's required string audience, subject and issuer. Callers
/// check their own maximum age, scope, replay identifiers and response fields.
pub(crate) fn verify(
    pem: &str,
    secrets: Option<&Path>,
    proof: &str,
    typ: &str,
    issuer: &str,
    audience: &str,
    leeway: i64,
) -> Option<Value> {
    if proof.len() > 128 * 1024 {
        return None;
    }
    let (signed, signature) = proof.rsplit_once('.')?;
    let (header, payload) = signed.split_once('.')?;
    if header.len() > 2048 || payload.contains('.') {
        return None;
    }
    let header: Header = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).ok()?).ok()?;
    if header.typ != typ {
        return None;
    }
    let key = select_key(pem, secrets, header.kid.as_deref())?;
    key.verify(
        &header.alg,
        signed.as_bytes(),
        &URL_SAFE_NO_PAD.decode(signature).ok()?,
    )?;
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
    let now = crate::platform::now_ms() / 1000;
    if claims["iss"] != issuer
        || claims["aud"] != audience
        || claims["sub"].as_str()?.trim().is_empty()
        || claims["exp"].as_i64()? <= now - leeway
    {
        return None;
    }
    if let Some(nbf) = claims.get("nbf") {
        if nbf.as_i64()? > now + leeway {
            return None;
        }
    }
    Some(claims)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{pkcs8::EncodePublicKey, SigningKey};
    use ml_dsa::{pkcs8::EncodePublicKey as _, Keypair, Signer};

    const TYP: &str = "t3-cloud-health+jwt";
    const ISSUER: &str = "https://relay.example";
    const AUDIENCE: &str = "t3-env:env";

    fn claims() -> Value {
        let now = crate::platform::now_ms() / 1000;
        json!({"iss":ISSUER,"aud":AUDIENCE,"sub":"user","iat":now,"exp":now+90})
    }

    fn result(pem: &str, store: Option<&Path>, token: &str) -> Option<Value> {
        verify(pem, store, token, TYP, ISSUER, AUDIENCE, 0)
    }

    fn ml_proof(key: &ml_dsa::SigningKey<MlDsa65>, header: Value, body: &Value) -> String {
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(body.to_string())
        );
        let signature: ml_dsa::Signature<MlDsa65> = key.sign(input.as_bytes());
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.encode()))
    }

    #[test]
    fn verifies_ml_dsa_65_only_for_its_bound_key_and_token_type() {
        let key = ml_dsa::SigningKey::<MlDsa65>::from_seed(&[29; 32].into());
        let public = key.verifying_key();
        let pem = super::super::pem("PUBLIC KEY", public.to_public_key_der().unwrap().as_bytes());
        let id = Key::parse(&pem).unwrap().id();
        let body = claims();
        let header = json!({"kid":id,"alg":"ML-DSA-65","typ":TYP});
        let token = ml_proof(&key, header.clone(), &body);
        assert_eq!(
            result(&pem.replace('\n', "\\n"), None, &token),
            Some(body.clone())
        );
        let mut other = header.clone();
        other["kid"] = json!("different");
        for bad in [
            other,
            json!({"kid":id,"alg":"EdDSA","typ":TYP}),
            json!({"alg":"ML-DSA-65","typ":"t3-cloud-mint+jwt"}),
            json!({"alg":"ML-DSA-65","typ":TYP,"kid":null}),
            json!({"alg":"ML-DSA-65","typ":TYP,"crit":["b64"]}),
        ] {
            assert!(result(&pem, None, &ml_proof(&key, bad, &body)).is_none());
        }
        let stranger = ml_dsa::SigningKey::<MlDsa65>::from_seed(&[31; 32].into());
        assert!(result(&pem, None, &ml_proof(&stranger, header, &body)).is_none());
        assert!(result(&pem, None, &token[..token.len() - 2]).is_none());
    }

    #[test]
    fn remains_compatible_with_an_unnamed_pin_and_checks_registered_claims() {
        let key = SigningKey::from_bytes(&[37; 32]);
        let pem = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        let accepted = |claims: &Value| result(&pem, None, &super::super::sign(&key, TYP, claims));
        let original = claims();
        assert_eq!(accepted(&original), Some(original.clone()));
        for (name, value) in [
            ("iss", json!("https://elsewhere.example")),
            ("aud", json!("elsewhere")),
            ("sub", Value::Null),
            ("exp", json!(1)),
            ("nbf", json!(i64::MAX)),
            ("exp", Value::Null),
        ] {
            let mut body = original.clone();
            body[name] = value;
            assert!(accepted(&body).is_none(), "{name}");
        }
    }

    #[test]
    fn a_rotated_home_cannot_fall_back_to_a_retired_key() {
        let dir = tempfile::tempdir().unwrap();
        let store = Some(dir.path());
        let old = SigningKey::from_bytes(&[41; 32]);
        let pem = old
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        let write = |name, bytes: &[u8]| {
            crate::managed_endpoint::write_secret(dir.path(), name, bytes).unwrap()
        };
        write(super::super::CLOUD_MINT_PUBLIC_KEY, pem.as_bytes());
        let body = claims();
        let retired = super::super::sign(&old, TYP, &body);
        assert_eq!(result(&pem, store, &retired), Some(body.clone()));
        let new = ml_dsa::SigningKey::<MlDsa65>::from_seed(&[43; 32].into());
        let public = new.verifying_key();
        let id = Key::Ml(Box::new(public.clone())).id();
        let entry = json!({"kid":id,"alg":"ML-DSA-65","jwk":{"alg":"ML-DSA-65","kty":"AKP","pub":URL_SAFE_NO_PAD.encode(public.encode())}});
        let active = ml_proof(&new, json!({"alg":"ML-DSA-65","typ":TYP,"kid":id}), &body);
        let set = |keys: Value| json!({"root":pem,"generation":1,"keys":keys}).to_string();
        write("cloud-mint-key-manifest", set(json!([entry])).as_bytes());
        assert!(result(&pem, store, &retired).is_none());
        assert_eq!(result(&pem, store, &active), Some(body));
        let mut bad = entry.clone();
        bad["kid"] = json!("wrong");
        for malformed in [
            "{".to_string(),
            set(json!([])),
            set(json!([entry, entry])),
            set(json!([entry, bad])),
        ] {
            write("cloud-mint-key-manifest", malformed.as_bytes());
            assert!(result(&pem, store, &retired).is_none());
            assert!(result(&pem, store, &active).is_none());
        }
    }
}
