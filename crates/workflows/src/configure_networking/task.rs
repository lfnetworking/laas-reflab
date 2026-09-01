use dal::{new_client, AsEasyTransaction, FKey};
use serde::{Deserialize, Serialize};
use tascii::{prelude::*, task_trait::AsyncRunnable};

use models::{
    dashboard::{Aggregate}
};

use common::prelude::macaddr;
use tracing::info;

use super::types::NetworkConfig;
use crate::{
    configure_networking::prod_network_config,
    resource_management::cisco::{self},
};

#[derive(Serialize, Deserialize)]
pub enum MacAddr {
    V6(macaddr::MacAddr6),
    V8(macaddr::MacAddr8),
}

/// Runs ConfigureNetworking for all hosts within an aggregate.
/// Can be used for rescuing a booking.
#[derive(Debug, Clone, Hash, Serialize, Deserialize)]
pub struct ConfigureAggregateNetworking {
    pub aggregate_id: FKey<Aggregate>,
}

tascii::mark_task!(ConfigureAggregateNetworking);
impl AsyncRunnable for ConfigureAggregateNetworking {
    type Output = bool;

    async fn execute_task(&mut self, _context: &Context) -> Result<Self::Output, TaskError> {
        info!("Starting Task: ConfigureAggregateNetworking");
        let mut client = new_client().await.unwrap();
        let mut transaction = client.easy_transaction().await.unwrap();

        let agg = self.aggregate_id.get(&mut transaction).await.unwrap();

        for inst in agg.instances(&mut transaction).await.unwrap() {
            let host_id = inst.linked_host.unwrap();
            let instance_id = inst.id;
            let net_config = prod_network_config(host_id, instance_id, &mut transaction).await;
            info!("Running nx run task with NetworkConfig: {net_config:?}");
            cisco::nx_run_network_task(net_config)
                .await
                .map_err(|e| TaskError::Reason(format!("Failed to configure network: {}", e)))?;
        }

        transaction.commit().await?;
        Ok(true)
    }

    fn identifier() -> TaskIdentifier {
        TaskIdentifier::named("ConfigureAggregateNetworkingTask").versioned(1)
    }

    fn timeout() -> std::time::Duration {
        std::time::Duration::from_secs_f64(600.0)
    }

    fn retry_count() -> usize {
        2
    }
}

/// A switch identifier holds the FQDN
/// for the switch

#[derive(Debug, Clone, Hash, Serialize, Deserialize)]
pub struct ConfigureNetworking {
    pub net_config: NetworkConfig,
}

tascii::mark_task!(ConfigureNetworking);
impl AsyncRunnable for ConfigureNetworking {
    type Output = bool;

    async fn execute_task(&mut self, _context: &Context) -> Result<Self::Output, TaskError> {
        cisco::nx_run_network_task(self.net_config.clone())
            .await
            .map_err(|e| TaskError::Reason(format!("Failed to configure network: {}", e)))?;
        // sonic::sonic_run_network_task(self.net_config.clone()).await;
        Ok(true)
    }

    fn identifier() -> TaskIdentifier {
        TaskIdentifier::named("ConfigureNetworkingTask").versioned(1)
    }

    fn timeout() -> std::time::Duration {
        std::time::Duration::from_secs_f64(600.0)
    }

    fn retry_count() -> usize {
        2
    }
}
