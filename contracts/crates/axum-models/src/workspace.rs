use std::fmt::{Display, Formatter};

use chrono::{DateTime, Utc};
use deprecation_macro::deprecated_since_client;
#[cfg(feature = "server")]
use garde::Validate;
#[cfg(feature = "pyo3")]
use pyo3::pyclass;
#[cfg(feature = "server")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(feature = "server")]
use crate::common::{validate_alphanumeric_name, validate_alphanumeric_name_opt};
use crate::{ComputeProviderModel, WorkspaceClusterDefaultsModel};

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "server", derive(Validate, JsonSchema))]
pub struct WorkSpaceArgs {
    #[cfg_attr(feature = "server", garde(skip))]
    pub organization_id: Uuid,
    #[cfg_attr(
        feature = "server",
        garde(length(min = 3, max = 32), custom(validate_alphanumeric_name))
    )]
    pub name: String,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct WorkspaceComputeInstanceTypeModel {
    /// Instance type (m5.2xlarge)
    pub instance_type: String,
    /// Instance memory (in MIB)
    pub memory: u32,
    /// Instance vcpu amount
    pub vcpus: u32,
}

#[derive(Default, Debug, Deserialize)]
#[cfg_attr(feature = "server", derive(Validate, JsonSchema))]
pub struct WorkspaceQueryArgs {
    #[cfg_attr(
        feature = "server",
        garde(length(min = 3, max = 32), custom(validate_alphanumeric_name_opt))
    )]
    pub name: Option<String>,
    #[cfg_attr(feature = "server", garde(skip))]
    pub organization_id: Option<Uuid>,
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "server", derive(Validate, JsonSchema))]
pub struct WorkspaceDetailsArgs {
    #[cfg_attr(
        feature = "server",
        garde(length(min = 3, max = 32), custom(validate_alphanumeric_name_opt))
    )]
    pub name: Option<String>,
    #[cfg_attr(feature = "server", garde(length(max = 512)))]
    pub description: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "server", garde(skip))]
    pub default_provider: Option<ComputeProviderModel>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "server", derive(JsonSchema))]
pub struct ComputeTimeModel {
    pub timestamp: DateTime<Utc>,
    // signed to be able to deserialize from postgres
    pub vcpu_hours: f64,
    // signed to be able to deserialize from postgres
    pub ram_mib_hours: f64,
    // signed to be able to deserialize from postgres
    pub storage_gb_hours: f64,
}

#[cfg_attr(feature = "pyo3", pyclass(from_py_object, get_all))]
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct WorkspaceWithUrlModel {
    #[serde(flatten)]
    pub workspace: WorkspaceModel,
    #[serde(rename = "url", alias = "full_url")]
    pub full_url: String,
    pub barebones_url: String,
}

#[cfg_attr(feature = "pyo3", pyclass(from_py_object, eq, eq_int))]
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq)]
#[cfg_attr(feature = "server", derive(JsonSchema))]
pub enum WorkspaceDeploymentModel {
    Aws,
    OnPrem,
}

#[cfg_attr(feature = "pyo3", pyclass(from_py_object, eq, eq_int))]
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq)]
#[cfg_attr(feature = "server", derive(JsonSchema))]
pub enum WorkspaceStateModel {
    Uninitialized,
    Pending,
    Active,
    Failed,
    Deleted,
}

impl Display for WorkspaceStateModel {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[deprecated_since_client]
#[cfg_attr(feature = "pyo3", pyclass(from_py_object, get_all))]
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct WorkspaceModel {
    /// Workspace ID -> UUID v7
    pub id: Uuid,
    /// Organization ID
    pub organization_id: Uuid,
    /// Workspace Name
    pub name: String,
    /// Workspace Description
    pub description: String,
    #[deprecated_since_client("0.11.0")]
    pub deployment: WorkspaceDeploymentModel,
    /// User who owns the Workspace
    pub creator_id: Uuid,
    #[deprecated_since_client("0.11.0")]
    pub status: WorkspaceStateModel,
    /// The AWS idle timeout, see [`AwsProviderModel::idle_timeout_mins`]
    #[cfg(feature = "server")]
    #[deprecated_since_client("0.14.0")]
    #[schemars(skip)]
    pub idle_timeout_mins: i32,
    /// Creation timestamp
    pub created_at: DateTime<Utc>,
    /// Last update timestamp
    pub updated_at: DateTime<Utc>,
    /// Timestamp of the last update
    pub deleted_at: Option<DateTime<Utc>>,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct AwsProviderModel {
    /// Whether the workspace can start clusters on this provider now
    pub available: bool,
    pub defaults: Option<WorkspaceClusterDefaultsModel>,
    /// The time an AWS cluster can be idle before it will be automatically killed
    pub idle_timeout_mins: Option<i32>,
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "server", derive(Validate, JsonSchema))]
pub struct AwsIdleTimeoutArgs {
    #[cfg_attr(feature = "server", garde(range(min = 10)))]
    pub idle_timeout_mins: i32,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct ServerlessProviderModel {
    /// Whether serverless compute is offered on this deployment
    pub available: bool,
    /// Whether serverless is enabled for this workspace
    pub enabled: bool,
    pub regions: Vec<String>,
    /// The region clients start serverless clusters in when they don't pick one
    pub default_region: String,
    /// The time a serverless cluster can be idle before it will be automatically killed
    pub idle_timeout_mins: i32,
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "server", derive(Validate, JsonSchema))]
pub struct ServerlessDefaultRegionArgs {
    #[cfg_attr(feature = "server", garde(skip))]
    pub region: String,
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "server", derive(Validate, JsonSchema))]
pub struct ServerlessIdleTimeoutArgs {
    #[cfg_attr(feature = "server", garde(range(min = 1)))]
    pub idle_timeout_mins: i32,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct WorkspaceProvidersModel {
    /// The provider clients start a cluster on when the user does not pick one
    pub default_provider: ComputeProviderModel,
    pub aws: AwsProviderModel,
    pub serverless: ServerlessProviderModel,
}
