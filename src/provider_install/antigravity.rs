//! Antigravity's vendor CLI install, using the shared `VendorCliInstallation`
//! path in [`super::vendor`].
use super::vendor::Vendor;
use crate::provider_status::ProcessEnv;

fn spec() -> Vendor {
    Vendor::antigravity()
}

pub(crate) async fn install(
    env: &ProcessEnv,
    verifying: impl FnOnce(),
) -> Result<(String, String), String> {
    spec().install(env, verifying).await
}
