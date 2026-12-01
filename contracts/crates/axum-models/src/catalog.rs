#[cfg(feature = "server")]
use std::sync::LazyLock;

use chrono::{DateTime, Utc};
#[cfg(feature = "server")]
use garde::Validate;
#[cfg(feature = "server")]
use regex::Regex;
#[cfg(feature = "server")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(feature = "server")]
static CATALOG_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9_-]{0,62}$").unwrap());
#[cfg(feature = "server")]
static ROLE_ARN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^arn:aws[a-z-]*:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]{1,512}$").unwrap()
});

/// Where a catalog lives.
#[cfg_attr(feature = "server", derive(JsonSchema, Validate))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CatalogLocationModel {
    /// An AWS Glue Data Catalog
    Glue {
        /// The region where Glue shows the databases
        // Both checked when the control plane parses the location
        #[cfg_attr(feature = "server", garde(skip))]
        region: String,
        /// The 12-digit AWS account id that owns the catalog, which Glue calls the catalog id
        #[cfg_attr(feature = "server", garde(skip))]
        catalog_id: String,
    },
    /// An S3 Tables table bucket. Its region and account are read from the ARN.
    S3Tables {
        // Checked when the control plane parses the ARN
        #[cfg_attr(feature = "server", garde(skip))]
        table_bucket_arn: String,
    },
}

#[cfg_attr(feature = "server", derive(JsonSchema, Validate))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CreateCatalogArgs {
    /// What queries pass as `catalog="<name>"`: lowercase letters, digits, `-` and `_`, unique in
    /// the workspace
    #[cfg_attr(feature = "server", garde(pattern(CATALOG_NAME)))]
    pub name: String,
    #[cfg_attr(feature = "server", garde(dive))]
    pub location: CatalogLocationModel,
    /// The IAM role in the customer's account that the control plane assumes to read the catalog
    #[cfg_attr(feature = "server", garde(inner(pattern(ROLE_ARN))))]
    #[serde(default)]
    pub role_arn: Option<String>,
}

/// Omitted fields are left as they are. A new location or role resets the catalog to `NotTested`.
#[cfg_attr(feature = "server", derive(JsonSchema, Validate))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct UpdateCatalogArgs {
    #[cfg_attr(feature = "server", garde(inner(pattern(CATALOG_NAME))))]
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "server", garde(dive))]
    pub location: Option<CatalogLocationModel>,
    #[cfg_attr(feature = "server", garde(inner(pattern(ROLE_ARN))))]
    #[serde(default)]
    pub role_arn: Option<String>,
}

/// Whether the workspace can reach the catalog.
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Copy, Deserialize, Serialize, Debug, PartialEq, Eq)]
pub enum CatalogStatusModel {
    /// Saved, and not tested since its location or role was set
    NotTested,
    /// The last test passed, and the workspace's clusters can use it
    Connected,
    /// The last test failed. `failure_kind` says what to fix.
    NeedsAccess,
}

/// What a catalog that needs access needs, to pick the fix to show.
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Copy, Deserialize, Serialize, Debug, PartialEq, Eq)]
pub enum CatalogFailureKindModel {
    /// The control plane could not assume the catalog's role with the catalog's external id:
    /// the role is missing, or its trust policy doesn't match `trust`
    ConnectionBroken,
    /// Lake Formation hasn't granted the catalog's role `DESCRIBE` on the databases or their tables
    LakeFormation,
    /// Glue returned no databases, which usually means Lake Formation hides them
    NoDatabasesVisible,
    /// A KMS key policy must allow the catalog's role `kms:Decrypt`
    Kms,
    /// A permissions boundary or service control policy denies the catalog's role
    Guardrail,
    /// There is no catalog at the saved region and account, or table bucket ARN
    NotFound,
    /// Anything else; `error` has the message
    Generic,
    /// The catalog's role can be assumed without the catalog's external id. Its trust policy
    /// needs the `sts:ExternalId` condition from `trust`.
    ExternalIdNotEnforced,
}

/// What the catalog's role must trust and may do, as IAM policies ready to paste, and a link that
/// creates the role with both.
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogTrustModel {
    pub external_id: String,
    /// Trusts Polars with the catalog's external id
    pub trust_policy: serde_json::Value,
    /// A Glue catalog's keeps a `<BUCKET_NAME>` placeholder until a data bucket is given
    pub permission_policy: serde_json::Value,
    /// Opens AWS CloudFormation with a stack that creates the role. A Glue catalog's stack page
    /// asks for the data bucket. Expires after two hours.
    pub quick_create_url: String,
    /// The role the quick-create stack creates, to save as `role_arn` once it exists
    pub stack_role_arn: String,
}

#[cfg_attr(feature = "server", derive(JsonSchema, Validate))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Default)]
pub struct CatalogTrustArgs {
    /// The S3 bucket that holds a Glue catalog's table files, or `*` for any bucket
    #[cfg_attr(feature = "server", garde(length(min = 1, max = 63)))]
    #[serde(default)]
    pub data_bucket: Option<String>,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogModel {
    pub id: Uuid,
    pub workspace_id: Uuid,
    pub name: String,
    pub location: CatalogLocationModel,
    /// The AWS region of an AWS catalog, for S3 Tables read from the ARN
    pub region: Option<String>,
    /// The AWS account that owns an AWS catalog, for S3 Tables read from the ARN
    pub account_id: Option<String>,
    /// The IAM role the control plane assumes to read the catalog
    pub role_arn: Option<String>,
    pub status: CatalogStatusModel,
    /// When the last test ran. `null` until one has.
    pub checked_at: Option<DateTime<Utc>>,
    /// The role the last test ran as
    pub checked_as_role_arn: Option<String>,
    /// Set exactly when `status` is `NeedsAccess`
    pub failure_kind: Option<CatalogFailureKindModel>,
    /// What went wrong in the last failed test, such as the call AWS refused and its message
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// Set on the responses of create, update and test, without a data bucket
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<CatalogTrustModel>,
}

#[cfg_attr(feature = "server", derive(JsonSchema, Validate))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq, Default)]
pub struct CatalogPageArgs {
    /// The `next_token` of the previous page
    #[cfg_attr(feature = "server", garde(length(max = 4096)))]
    #[serde(default)]
    pub next_token: Option<String>,
}

/// Glue databases, or S3 Tables namespaces.
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogNamespacesModel {
    pub namespaces: Vec<String>,
    /// Pass back to get the next page; `null` on the last one
    pub next_token: Option<String>,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogTableModel {
    pub namespace: String,
    pub name: String,
    /// Whether this is an Iceberg table, which queries can read
    pub iceberg: bool,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogTablesModel {
    pub tables: Vec<CatalogTableModel>,
    /// Pass back to get the next page; `null` on the last one
    pub next_token: Option<String>,
}

#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogColumnModel {
    /// The Iceberg field id, when the catalog has it
    pub field_id: Option<i32>,
    pub name: String,
    /// The type as the catalog reports it: the Hive type of a Glue column, or the Iceberg type of
    /// an S3 Tables column
    #[serde(rename = "type")]
    pub column_type: String,
    pub required: Option<bool>,
    pub doc: Option<String>,
}

/// A table's current columns: from its Glue columns, or from its S3 Tables `metadata.json`.
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
pub struct CatalogTableSchemaModel {
    pub namespace: String,
    pub name: String,
    pub iceberg: bool,
    pub columns: Vec<CatalogColumnModel>,
}

#[cfg_attr(feature = "server", derive(JsonSchema, Validate))]
#[derive(Clone, Deserialize, Serialize, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CatalogCredentialsArgs {
    /// What queries pass as `catalog="<name>"`
    #[cfg_attr(feature = "server", garde(length(min = 1, max = 255)))]
    pub catalog_name: String,
}

/// Credentials of a connected catalog's role, the same a cluster gets, with where the catalog is.
#[cfg_attr(feature = "server", derive(JsonSchema))]
#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct CatalogCredentialsModel {
    pub location: CatalogLocationModel,
    /// The AWS region of the catalog, for S3 Tables read from the ARN
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    /// Absent for static keys, which never expire
    pub expiration: Option<DateTime<Utc>>,
}

impl std::fmt::Debug for CatalogCredentialsModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogCredentialsModel")
            .field("location", &self.location)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("expiration", &self.expiration)
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use garde::Validate;
    use serde_json::json;

    use super::*;

    #[test]
    fn create_args_take_the_location_as_a_tagged_enum() {
        let args: CreateCatalogArgs = serde_json::from_value(json!({
            "name": "sales",
            "location": {"glue": {"region": "eu-west-1", "catalog_id": "111122223333"}}
        }))
        .unwrap();
        assert!(args.validate().is_ok());

        let args: CreateCatalogArgs = serde_json::from_value(json!({
            "name": "events",
            "location": {"s3_tables": {"table_bucket_arn": "arn:aws:s3tables:eu-west-1:111122223333:bucket/events"}}
        }))
        .unwrap();
        assert!(args.validate().is_ok());

        let args: CreateCatalogArgs = serde_json::from_value(json!({
            "name": "sales",
            "location": {"glue": {"region": "eusc-de-east-1", "catalog_id": "111122223333"}}
        }))
        .unwrap();
        assert!(args.validate().is_ok());

        let args: CreateCatalogArgs = serde_json::from_value(json!({
            "name": "sales",
            "location": {"glue": {"region": "eu-west-1", "catalog_id": "111122223333"}},
            "role_arn": "arn:aws:iam::111122223333:role/polars-catalog"
        }))
        .unwrap();
        assert!(args.validate().is_ok());
    }

    #[test]
    fn create_args_are_validated() {
        let invalid = [
            json!({"name": "Sales", "location": {"glue": {"region": "eu-west-1", "catalog_id": "111122223333"}}}),
            json!({"name": "-sales", "location": {"glue": {"region": "eu-west-1", "catalog_id": "111122223333"}}}),
            json!({"name": "sales", "location": {"glue": {"region": "eu-west-1", "catalog_id": "111122223333"}}, "role_arn": "arn:aws:iam::1111:role/r"}),
            json!({"name": "sales", "location": {"glue": {"region": "eu-west-1", "catalog_id": "111122223333"}}, "role_arn": "arn:aws:s3:::bucket"}),
        ];
        for body in invalid {
            let args: CreateCatalogArgs = serde_json::from_value(body.clone()).unwrap();
            assert!(args.validate().is_err(), "{body}");
        }
    }
}
