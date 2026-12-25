//! Shared application state: config + model list + outbound clients + the
//! proxy pool.

use std::sync::Arc;

use crate::channels::ExpressClient;
use crate::config::{Config, ModelFile};
use crate::httpx;
use crate::nodes::NodePool;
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
        let dir = crate::config::data_dir();

        // The non-pool route: socks5 when configured, otherwise direct.
        // Redirects are off (image hops are rechecked one by one, §9.3).
        let direct = httpx::build_direct_client(&config)?;

        let express = if config.express_enabled() {
            Some(ExpressClient::new(direct.clone(), &config.express))
        } else {
            None
        };

        // Proxy pool: optional `nodes.yaml` next to the binary. A broken
        // file is fatal like a broken config.yaml; a missing one disables
        // the pool and everything goes through `direct`.
        let nodes = crate::nodes::cfg::load(&dir).unwrap_or_else(|e| {
            eprintln!("aps2api: {e}");
            std::process::exit(1);
        });
        let secret = (!config.api_key.trim().is_empty()).then(|| config.api_key.clone());
        let pool = NodePool::new(nodes, dir, direct, secret);

        let ctx = Arc::new(Ctx {
            config: config.clone(),
            express,
            pool,
        });

        Ok(AppState {
            config,
            models,
            ctx,
        })
    }
}
