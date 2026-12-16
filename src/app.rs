//! Shared application state: config + model list + outbound clients.

use std::sync::Arc;

use crate::channels::ExpressClient;
use crate::config::{Config, ModelFile};
use crate::httpx;
use crate::pipeline::Ctx;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub models: Arc<ModelFile>,
    pub ctx: Arc<Ctx>,
}

impl AppState {
    /// Build the outbound clients and the pipeline context. The express
    /// client exists only when its credentials are configured (spec §2.2);
    /// a request that needs it then fails with a clear 400 instead of a dial.
    pub fn build(config: Config, models: ModelFile) -> Result<Self, String> {
        let config = Arc::new(config);
        let models = Arc::new(models);

        let express = if config.express_enabled() {
            let http = httpx::build_express_client(&config)?;
            Some(ExpressClient::new(http, &config.express))
        } else {
            None
        };

        // Remote image fetcher: same proxy posture as the express client
        // (socks5 attached / direct), redirects disabled for per-hop SSRF
        // rechecks, see §9.3.
        let image_client = httpx::build_image_client(&config)?;

        let ctx = Arc::new(Ctx {
            config: config.clone(),
            express,
            image_client,
        });

        Ok(AppState {
            config,
            models,
            ctx,
        })
    }
}
