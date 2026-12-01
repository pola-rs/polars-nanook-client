use std::time::Duration;

use anyhow::anyhow;
use polars_axum_models::{
    ComputeProviderModel, ComputeStatusModel, DBCPUArchitectureModel, InstanceSpecsModel,
    WorkspaceClusterDefaultsModel, WorkspaceProvidersModel,
};
use pyo3::{pyclass, pymethods};
use uuid::Uuid;

use crate::{ApiError, ApiResult, Client, ClientConfig};

async fn get_providers<'a>(
    client: &Client,
    cached: &'a mut Option<WorkspaceProvidersModel>,
    workspace_id: Uuid,
) -> anyhow::Result<&'a WorkspaceProvidersModel> {
    if cached.is_none() {
        *cached = Some(client.get_workspace_providers(workspace_id).await?);
    }
    Ok(cached.as_ref().unwrap())
}

async fn get_defaults<'a>(
    client: &Client,
    cached: &'a mut Option<WorkspaceProvidersModel>,
    workspace_id: Uuid,
    provider: ComputeProviderModel,
) -> anyhow::Result<Option<&'a WorkspaceClusterDefaultsModel>> {
    Ok(match provider {
        ComputeProviderModel::Aws => get_providers(client, cached, workspace_id)
            .await?
            .aws
            .defaults
            .as_ref(),
        ComputeProviderModel::Serverless => None,
    })
}

#[expect(clippy::too_many_arguments)]
pub async fn resolve_compute_context_specs(
    client: Client,
    workspace_id: Uuid,
    mut cpus: Option<u32>,
    mut memory: Option<u32>,
    cpu_architectures: Option<Vec<DBCPUArchitectureModel>>,
    mut instance_type: Option<String>,
    storage: Option<u32>,
    cluster_size: Option<u32>,
    provider: Option<ComputeProviderModel>,
    mut region: Option<String>,
) -> ApiResult<ComputeContextSpecs> {
    let provider = ClientConfig::resolve_default_provider(provider);

    if instance_type.is_some()
        && (cpus.is_some() || memory.is_some() || cpu_architectures.is_some())
    {
        return Err(ApiError::ComputeClusterMisspecified(
            "cannot specify both `instance_type` AND (`memory` or `cpus` or `cpu_architectures`)"
                .into(),
        ));
    }

    if (memory.is_some() && cpus.is_none()) || (memory.is_none() && cpus.is_some()) {
        return Err(ApiError::ComputeClusterMisspecified(
            "`cpus` and `memory` must be specified together".into(),
        ));
    }

    let mut providers = None;

    let workspace_default = provider.is_none();
    let provider = match provider {
        Some(provider) => provider,
        None => {
            get_providers(&client, &mut providers, workspace_id)
                .await?
                .default_provider
        },
    };
    if provider == ComputeProviderModel::Aws && region.is_some() {
        let hint = if workspace_default {
            " (the provider comes from the workspace default)"
        } else {
            ""
        };
        return Err(ApiError::ComputeClusterMisspecified(
            format!("`region` is only supported with `provider=\"serverless\"`{hint}").into(),
        ));
    }
    if provider == ComputeProviderModel::Serverless && region.is_none() {
        region = Some(
            get_providers(&client, &mut providers, workspace_id)
                .await?
                .serverless
                .default_region
                .clone(),
        );
    }
    if memory.is_none() && cpus.is_none() && instance_type.is_none() {
        let Some(defaults) = get_defaults(&client, &mut providers, workspace_id, provider).await?
        else {
            return Err(ApiError::ComputeClusterMisspecified(
                "Compute specification not provided and no defaults available for workspace."
                    .into(),
            ));
        };

        match &defaults.instance_specs {
            InstanceSpecsModel::InstanceType { standard } => {
                instance_type = Some(standard.clone());
            },
            InstanceSpecsModel::Specs {
                cpus: cpus_d,
                ram_gb: ram_gb_d,
                ..
            } => {
                cpus = Some(*cpus_d);
                memory = Some(*ram_gb_d);
            },
        }
    }

    let cpu_architectures_resolved = if instance_type.is_some() {
        None
    } else if let Some(cpu_architectures) = cpu_architectures
        && !cpu_architectures.is_empty()
    {
        Some(cpu_architectures)
    } else if let Some(defaults) =
        get_defaults(&client, &mut providers, workspace_id, provider).await?
        && let InstanceSpecsModel::Specs {
            cpu_architectures, ..
        } = &defaults.instance_specs
        && !cpu_architectures.is_empty()
    {
        Some(cpu_architectures.clone())
    } else {
        Some(vec![DBCPUArchitectureModel::Arm64])
    };

    let storage_resolved = if let Some(storage) = storage {
        Some(storage)
    } else {
        get_defaults(&client, &mut providers, workspace_id, provider)
            .await?
            .and_then(|d| d.storage.map(|x| x as u32))
    };

    let cluster_size_resolved = if let Some(cluster_size) = cluster_size {
        cluster_size
    } else {
        get_defaults(&client, &mut providers, workspace_id, provider)
            .await?
            .map(|d| d.cluster_size as u32)
            .unwrap_or(1)
    };

    Ok(ComputeContextSpecs {
        cpus,
        memory,
        cpu_architectures: cpu_architectures_resolved,
        instance_type,
        storage: storage_resolved,
        cluster_size: cluster_size_resolved,
        provider: Some(provider),
        region,
    })
}

pub async fn poll_compute_status_until(
    client: Client,
    workspace_id: Uuid,
    cluster_id: Uuid,
    desired_state: ComputeStatusModel,
    start_delay: Duration,
    interval: Duration,
    timeout: Duration,
) -> ApiResult<ComputeStatusModel> {
    let status = client
        .get_compute_cluster(workspace_id, cluster_id)
        .await?
        .status;

    if status == desired_state {
        return Ok(status);
    }

    let max_polls = (timeout.saturating_sub(start_delay)).as_secs() / interval.as_secs();

    tokio::time::sleep(start_delay).await;

    for i in 0..max_polls {
        tracing::debug!("Polling compute status (try {i})");

        let status = client
            .get_compute_cluster(workspace_id, cluster_id)
            .await?
            .status;

        tracing::debug!("Got compute status {status:?}");

        if status == desired_state {
            return Ok(status);
        } else if status == ComputeStatusModel::Failed {
            let msg = "Compute cluster in failed state";
            tracing::info!(msg);
            return Err(anyhow!(msg).into());
        }

        tokio::time::sleep(interval).await;
    }

    let msg = format!(
        "Compute context failed to reach desired state {desired_state:?} after polling for {} seconds",
        timeout.as_secs()
    );
    tracing::info!(msg);
    Err(anyhow!(msg).into())
}

#[pyclass(from_py_object, get_all)]
#[derive(Debug, Clone)]
pub struct ComputeContextSpecs {
    pub cpus: Option<u32>,
    pub memory: Option<u32>,
    pub cpu_architectures: Option<Vec<DBCPUArchitectureModel>>,
    pub instance_type: Option<String>,
    pub storage: Option<u32>,
    pub cluster_size: u32,
    pub provider: Option<ComputeProviderModel>,
    pub region: Option<String>,
}

#[pymethods]
impl ComputeContextSpecs {
    #[new]
    #[pyo3(signature=(*, cpus=None, memory=None, cpu_architectures=None, instance_type=None, storage=None, cluster_size, provider=None, region=None)
    )]
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        cpus: Option<u32>,
        memory: Option<u32>,
        cpu_architectures: Option<Vec<DBCPUArchitectureModel>>,
        instance_type: Option<String>,
        storage: Option<u32>,
        cluster_size: u32,
        provider: Option<ComputeProviderModel>,
        region: Option<String>,
    ) -> Self {
        Self {
            cpus,
            memory,
            cpu_architectures,
            instance_type,
            storage,
            cluster_size,
            provider,
            region,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use polars_axum_models::{AwsProviderModel, DBCPUArchitectureModel, ServerlessProviderModel};
    use rstest::{fixture, rstest};
    use testresult::TestResult;
    use uuid::Uuid;

    use super::*;
    use crate::{Client, MockControlPlaneClient};

    #[fixture]
    fn client() -> Client {
        Arc::new(MockControlPlaneClient::new())
    }

    fn aws_providers(defaults: Option<WorkspaceClusterDefaultsModel>) -> WorkspaceProvidersModel {
        WorkspaceProvidersModel {
            default_provider: ComputeProviderModel::Aws,
            aws: AwsProviderModel {
                available: true,
                defaults,
                idle_timeout_mins: Some(60),
            },
            serverless: ServerlessProviderModel {
                available: false,
                enabled: false,
                regions: Vec::new(),
                default_region: "us-east-2".to_owned(),
                idle_timeout_mins: 5,
            },
        }
    }

    // Helper to call with commonly used defaults for storage and cluster_size
    async fn resolve(
        client: Client,
        cpus: Option<u32>,
        memory: Option<u32>,
        cpu_architectures: Option<Vec<DBCPUArchitectureModel>>,
        instance_type: Option<String>,
    ) -> ApiResult<ComputeContextSpecs> {
        resolve_compute_context_specs(
            client,
            Uuid::now_v7(),
            cpus,
            memory,
            cpu_architectures,
            instance_type,
            Some(16), // storage — explicit, avoids defaults fetch
            Some(1),  // cluster_size — explicit, avoids defaults fetch
            Some(ComputeProviderModel::Aws),
            None,
        )
        .await
    }

    fn providers_client(default_provider: Option<ComputeProviderModel>) -> Client {
        let mut mock = MockControlPlaneClient::new();
        mock.expect_get_workspace_providers()
            .times(0..=1)
            .returning(move |_| {
                let providers = aws_providers(None);
                Ok(WorkspaceProvidersModel {
                    default_provider: default_provider.unwrap_or(ComputeProviderModel::Aws),
                    serverless: ServerlessProviderModel {
                        default_region: "eu-west-1".to_owned(),
                        ..providers.serverless
                    },
                    ..providers
                })
            });
        Arc::new(mock)
    }

    #[rstest]
    #[case::serverless(
        None,
        Some(ComputeProviderModel::Serverless),
        Some("us-east-2"),
        Ok(Some("us-east-2"))
    )]
    #[case::serverless_without_region(
        None,
        Some(ComputeProviderModel::Serverless),
        None,
        Ok(Some("eu-west-1"))
    )]
    #[case::aws_with_region(
        None,
        Some(ComputeProviderModel::Aws),
        Some("us-east-2"),
        Err("`region` is only supported with `provider=\"serverless\"`")
    )]
    #[case::default_serverless_without_region(
        Some(ComputeProviderModel::Serverless),
        None,
        None,
        Ok(Some("eu-west-1"))
    )]
    #[case::default_aws_with_region(
        Some(ComputeProviderModel::Aws),
        None,
        Some("us-east-2"),
        Err(
            "`region` is only supported with `provider=\"serverless\"` (the provider comes from the workspace default)"
        )
    )]
    #[tokio::test]
    async fn test_resolve_region(
        #[case] default_provider: Option<ComputeProviderModel>,
        #[case] provider: Option<ComputeProviderModel>,
        #[case] region: Option<&str>,
        #[case] expected: Result<Option<&str>, &str>,
    ) -> TestResult {
        let result = resolve_compute_context_specs(
            providers_client(default_provider),
            Uuid::now_v7(),
            Some(2),
            Some(4),
            None,
            None,
            Some(16),
            Some(1),
            provider,
            region.map(str::to_owned),
        )
        .await;
        match expected {
            Ok(resolved) => assert_eq!(result?.region.as_deref(), resolved),
            Err(error) => assert_eq!(result.unwrap_err().to_string(), error),
        }
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_instance_type_and_cpus(client: Client) -> TestResult {
        let err = resolve(client, Some(4), None, None, Some("t3.micro".into()))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot specify both `instance_type`"),
            "unexpected error: {err}"
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_instance_type_and_memory(client: Client) -> TestResult {
        let err = resolve(client, None, Some(8), None, Some("t3.micro".into()))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot specify both `instance_type`")
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_instance_type_and_cpu_architectures(client: Client) -> TestResult {
        let err = resolve(
            client,
            None,
            None,
            Some(vec![DBCPUArchitectureModel::X86_64]),
            Some("t3.micro".into()),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot specify both `instance_type`")
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_cpus_without_memory(client: Client) -> TestResult {
        let err = resolve(client, Some(4), None, None, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("`cpus` and `memory` must be specified together")
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_memory_without_cpus(client: Client) -> TestResult {
        let err = resolve(client, None, Some(8), None, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("`cpus` and `memory` must be specified together")
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_instance_type(client: Client) -> TestResult {
        let specs = resolve(client, None, None, None, Some("t3.micro".into())).await?;
        assert_eq!(specs.instance_type, Some("t3.micro".into()));
        assert_eq!(specs.cpu_architectures, None);
        assert_eq!(specs.cluster_size, 1);

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_cpus_and_memory(client: Client) -> TestResult {
        let specs = resolve(
            client,
            Some(4),
            Some(8),
            Some(vec![DBCPUArchitectureModel::X86_64]),
            None,
        )
        .await?;
        assert_eq!(specs.cpus, Some(4));
        assert_eq!(specs.memory, Some(8));

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_cpus_memory_defaults_to_arm64() -> TestResult {
        let mut mock = MockControlPlaneClient::new();
        mock.expect_get_workspace_providers()
            .returning(move |_| Ok(aws_providers(None)));
        let client = Arc::new(mock);
        let specs = resolve(client, Some(4), Some(8), None, None).await?;
        assert_eq!(
            specs.cpu_architectures,
            Some(vec![DBCPUArchitectureModel::Arm64])
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_explicit_cpu_architecture_preserved(client: Client) -> TestResult {
        let specs = resolve(
            client,
            Some(4),
            Some(8),
            Some(vec![DBCPUArchitectureModel::X86_64]),
            None,
        )
        .await?;
        assert_eq!(
            specs.cpu_architectures,
            Some(vec![DBCPUArchitectureModel::X86_64])
        );

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_resolve_instance_type_cpu_architectures_stays_none(client: Client) -> TestResult {
        let specs = resolve(client, None, None, None, Some("t3.micro".into())).await?;
        assert_eq!(specs.cpu_architectures, None);
        Ok(())
    }

    #[tokio::test]
    async fn test_resolve_get_defaults() -> TestResult {
        // mock default specs
        let mut mock = MockControlPlaneClient::new();
        mock.expect_get_workspace_providers().returning(move |_| {
            Ok(aws_providers(Some(WorkspaceClusterDefaultsModel {
                instance_specs: InstanceSpecsModel::Specs {
                    cpus: 5,
                    ram_gb: 10,
                    cpu_architectures: vec![DBCPUArchitectureModel::Arm64],
                },
                storage: None,
                cluster_size: 0,
            })))
        });
        let client = Arc::new(mock);

        let specs = resolve(client, None, None, None, None).await?;

        assert_eq!(specs.cpus, Some(5));
        assert_eq!(specs.memory, Some(10));
        assert_eq!(
            specs.cpu_architectures,
            Some(vec![DBCPUArchitectureModel::Arm64])
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_resolve_get_defaults_instance_type() -> TestResult {
        let mut mock = MockControlPlaneClient::new();
        mock.expect_get_workspace_providers().returning(move |_| {
            Ok(aws_providers(Some(WorkspaceClusterDefaultsModel {
                instance_specs: InstanceSpecsModel::InstanceType {
                    standard: "small".to_string(),
                },
                storage: None,
                cluster_size: 0,
            })))
        });
        let client = Arc::new(mock);

        let specs = resolve(client, None, None, None, None).await?;

        assert_eq!(specs.instance_type, Some("small".into()));

        Ok(())
    }
}
