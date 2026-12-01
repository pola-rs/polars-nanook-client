use std::sync::Arc;

use anyhow::Context;
use chrono::{DateTime, Utc};
use client_core::utils::python_version_string;
use client_core::{AutoRefreshApiControlPlaneClient, ControlPlaneClient};
use pc_observatory_models::convert::{
    description_to_ir_visualization, description_to_physical_visualization,
};
use polars_axum_models::{
    QueryFailedArgs, QueryHostInfoModel, QueryObservedPlanArgs, QueryPhysNodeMetricsModel,
    QueryStartedArgs, QueryUpdateArgs,
};
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use uuid::Uuid;

use crate::CTRL_PLN_CLIENT_GLOBAL;
use crate::cloud_export::QueryId;

#[derive(Clone)]
pub(crate) struct CloudApiClient {
    client: Arc<AutoRefreshApiControlPlaneClient>,
    workspace_id: Uuid,
    host_info: QueryHostInfoModel,
}

impl CloudApiClient {
    pub fn new(workspace_id: Uuid) -> Self {
        Self {
            client: CTRL_PLN_CLIENT_GLOBAL.clone(),
            workspace_id,
            host_info: collect_host_info(),
        }
    }

    pub async fn submit_started(
        &self,
        query_id: QueryId,
        timestamp: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let started = QueryStartedArgs {
            timestamp,
            host_info: Some(self.host_info.clone()),
        };
        self.client
            .observe_query_started(self.workspace_id, query_id, started)
            .await
            .context("failed to register query")
    }

    pub async fn submit_plan(
        &self,
        query_id: QueryId,
        timestamp: DateTime<Utc>,
        ir_plan: &[u8],
        physical_plan: &Option<Vec<u8>>,
    ) -> anyhow::Result<()> {
        let ir_plan = try_serialize_to_ir_plan_visualization(ir_plan).unwrap_or_else(|error| {
            tracing::warn!(?query_id, ?error, "failed to serialize IR plan");
            None
        });
        let phys_plan = physical_plan.as_deref().and_then(|physical_plan| {
            try_serialize_to_phys_plan_visualization(physical_plan).unwrap_or_else(|error| {
                tracing::warn!(?query_id, ?error, "failed to serialize physical plan");
                None
            })
        });

        let update = QueryUpdateArgs {
            timestamp,
            plan: Some(QueryObservedPlanArgs { ir_plan, phys_plan }),
            metrics: None,
            is_final: false,
        };

        self.client
            .observe_query_update(self.workspace_id, query_id, update)
            .await
            .context("failed to submit plan")
    }

    pub async fn submit_metrics(
        &self,
        query_id: QueryId,
        timestamp: DateTime<Utc>,
        metrics: Vec<QueryPhysNodeMetricsModel>,
        is_final: bool,
    ) -> anyhow::Result<()> {
        let update = QueryUpdateArgs {
            timestamp,
            plan: None,
            metrics: Some(metrics),
            is_final,
        };

        self.client
            .observe_query_update(self.workspace_id, query_id, update)
            .await
            .context("failed to submit metrics")
    }

    pub async fn submit_failed(
        &self,
        query_id: QueryId,
        timestamp: DateTime<Utc>,
        error: String,
    ) -> anyhow::Result<()> {
        self.client
            .observe_query_failed(
                self.workspace_id,
                query_id,
                QueryFailedArgs { timestamp, error },
            )
            .await
            .context("failed to mark query failed")
    }
}

fn collect_host_info() -> QueryHostInfoModel {
    let cpus = std::thread::available_parallelism()
        .ok()
        .and_then(|cpus| u32::try_from(cpus.get()).ok());
    let system = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    let memory_bytes = match system.total_memory() {
        0 => None,
        physical_memory => Some(
            system
                .cgroup_limits()
                .map_or(physical_memory, |limits| limits.total_memory),
        ),
    };
    QueryHostInfoModel {
        python_version: python_version_string(),
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        cpus,
        memory_bytes,
    }
}

fn try_serialize_to_ir_plan_visualization(
    ir_plan_description: &[u8],
) -> anyhow::Result<Option<serde_json::Value>> {
    let ir_nodes = rmp_serde::from_slice(ir_plan_description).context("failed to parse IR plan")?;
    let json = serde_json::to_value(description_to_ir_visualization(ir_nodes))
        .context("failed to serialize IR plan")?;
    Ok(Some(json))
}

fn try_serialize_to_phys_plan_visualization(
    phys_plan_description: &[u8],
) -> anyhow::Result<Option<serde_json::Value>> {
    let Some(phys_nodes) =
        rmp_serde::from_slice(phys_plan_description).context("failed to parse physical plan")?
    else {
        return Ok(None);
    };
    let json = serde_json::to_value(description_to_physical_visualization(phys_nodes))
        .context("failed to serialize physical plan")?;
    Ok(Some(json))
}
