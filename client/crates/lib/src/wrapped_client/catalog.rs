#![allow(clippy::result_large_err)]

use client_core::{ApiError, RUNTIME};
use polars_axum_models::{CatalogCredentialsModel, CatalogLocationModel};
use pyo3::types::{PyDict, PyDictMethods};
use pyo3::{Bound, Py, PyResult, Python, pymethods};
use uuid::Uuid;

use crate::entry::EnterRustExt;
use crate::wrapped_client::WrappedAPIClient;

/// The catalog entry and FileIO properties, keyed as the compute plane's executor hands them to
/// `aws_catalog.py`, so the same resolver code runs on both.
fn into_entry_and_properties<'py>(
    py: Python<'py>,
    credentials: CatalogCredentialsModel,
) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
    let entry = PyDict::new(py);
    match credentials.location {
        CatalogLocationModel::Glue { region, catalog_id } => {
            entry.set_item("kind", "glue")?;
            entry.set_item("region", region)?;
            entry.set_item("catalog_id", catalog_id)?;
        },
        CatalogLocationModel::S3Tables { table_bucket_arn } => {
            entry.set_item("kind", "s3_tables")?;
            entry.set_item("region", credentials.region)?;
            entry.set_item("table_bucket_arn", table_bucket_arn)?;
        },
    }

    let properties = PyDict::new(py);
    properties.set_item("s3.access-key-id", credentials.access_key_id)?;
    properties.set_item("s3.secret-access-key", credentials.secret_access_key)?;
    if !credentials.session_token.is_empty() {
        properties.set_item("s3.session-token", credentials.session_token)?;
    }
    // Polars renews credentials only when they come with an expiry.
    if let Some(expiration) = credentials.expiration {
        properties.set_item(
            "s3.session-token-expires-at-ms",
            expiration.timestamp_millis().to_string(),
        )?;
    }
    Ok((entry, properties))
}

#[pymethods]
impl WrappedAPIClient {
    /// The `(entry, properties)` pair `pc_catalog_credentials.fetch` returns on a cluster.
    pub fn get_catalog_credentials(
        &self,
        py: Python,
        workspace_id: Uuid,
        catalog_name: String,
    ) -> Result<(Py<PyDict>, Py<PyDict>), ApiError> {
        let credentials = py.enter_rust(|| {
            RUNTIME.block_on(
                self.client
                    .get_catalog_credentials(workspace_id, catalog_name),
            )?
        })?;
        let (entry, properties) = into_entry_and_properties(py, credentials)?;
        Ok((entry.unbind(), properties.unbind()))
    }
}
