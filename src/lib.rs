pub mod config;
pub mod dispatch;
pub mod http;
pub mod ledger;
pub mod mcp;
pub mod ops;
pub mod probe;
pub mod roe;
pub mod slc;
pub mod store;
pub mod telegram;

#[cfg(test)]
pub(crate) mod testutil;

use std::sync::Arc;

use anyhow::Context;
use config::Config;
use dispatch::Dispatcher;
use ledger::LedgerState;
use sqlx::SqlitePool;
use store::Store;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub store: Store,
    pub dispatcher: Dispatcher,
    pub ledger: LedgerState,
    /// Sidecar ops daemon client (plan M6.3); present only when the
    /// `SWARM_OPS_DAEMON_URL`/`SWARM_OPS_DAEMON_TOKEN` pair is configured.
    pub ops: Option<ops::OpsClient>,
}

impl AppState {
    /// Build the full state from its parts. The ledger holder pairs
    /// `slc_mcp_url`/`slc_mcp_token` (config validation guarantees they
    /// arrive together) into the outbound SLC client; the same pairing rule
    /// builds the ops daemon client.
    pub fn assemble(config: Arc<Config>, store: Store, dispatcher: Dispatcher) -> Self {
        let slc = match (&config.slc_mcp_url, &config.slc_mcp_token) {
            (Some(url), Some(token)) => {
                Some(slc::SlcClient::new(url.clone(), token.expose().to_string()))
            }
            _ => None,
        };
        let ops = match (&config.ops_daemon_url, &config.ops_daemon_token) {
            (Some(url), Some(token)) => {
                Some(ops::OpsClient::new(url.clone(), token.expose().to_string()))
            }
            _ => None,
        };
        Self {
            config,
            store,
            dispatcher,
            ledger: LedgerState::new(slc),
            ops,
        }
    }

    pub async fn initialize(config: Config) -> anyhow::Result<Self> {
        let config = Arc::new(config);
        let store = Store::connect(&config)
            .await
            .context("initialize SQLite state store")?;
        let dispatcher = Dispatcher::new(config.clone(), store.clone())
            .context("initialize downstream clients")?;
        Ok(Self::assemble(config, store, dispatcher))
    }

    pub fn pool(&self) -> &SqlitePool {
        self.store.pool()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn initialize_builds_store_and_dispatcher() -> anyhow::Result<()> {
        let path = crate::testutil::temp_db_path("lib");
        let config = crate::testutil::fixture_config(&path);
        let state = AppState::initialize(config).await?;
        let _ = state.pool();
        crate::testutil::remove_db_files(&path).await;
        Ok(())
    }
}
