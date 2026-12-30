//! Codex's vendor CLI install, using the shared `VendorCliInstallation`
//! path in [`super::vendor`].
use super::vendor::{Step, Vendor};
use crate::provider_status::ProcessEnv;

fn spec() -> Vendor {
    Vendor::codex()
}

pub(crate) async fn install(
    env: &ProcessEnv,
    progress: impl FnMut(Step),
) -> Result<(String, String), String> {
    spec().install(env, progress).await
}
