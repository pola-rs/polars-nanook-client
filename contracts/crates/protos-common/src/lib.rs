pub mod macros;

pub use prost;
pub use tonic;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/includes.rs"));
}

pub(crate) mod common {
    pub use crate::proto::polars_cloud::common::*;
}

pub const MAX_MESSAGE_LENGTH_UNLIMITED: usize = usize::MAX;

pub mod query_info;
use std::fmt::{Debug, Display, Formatter};
use std::marker::PhantomData;
use std::str::FromStr;

pub use identifier::{ComputeIdentifier, QueryIdentifier, TaskIdentifier};
pub use prost::bytes::Bytes;
pub use query_info::*;
use serde::{Deserialize, Serialize};
use tonic::Status;
use uuid::Uuid;

impl From<String> for common::Destination {
    fn from(value: String) -> Self {
        Self { destination: value }
    }
}

pub type PlanFormat = common::PlanFormat;
pub type QueryPlans = common::QueryPlans;
pub type ComputeVersions = common::ComputeVersions;
pub type LineageContext = common::LineageContext;

mod identifier {
    use super::*;

    pub type TaskIdentifier = Identifier<TaskIdKind>;
    pub type QueryIdentifier = Identifier<QueryIdKind>;
    pub type ComputeIdentifier = Identifier<ComputeIdKind>;

    /// Compile-time compute identifier kind. Can't be instantiated on purpose.
    #[derive(Copy, Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
    pub enum ComputeIdKind {}

    /// Compile-time query identifier kind. Can't be instantiated on purpose.
    #[derive(Copy, Clone, Debug, Hash, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
    pub enum QueryIdKind {}

    /// Compile-time task identifier kind. Can't be instantiated on purpose.
    #[derive(Copy, Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
    pub enum TaskIdKind {}

    #[derive(Copy, Clone, Debug, Hash, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
    pub struct Identifier<Kind> {
        pub inner: Uuid,
        pub _kind: PhantomData<Kind>,
    }

    impl<K> Display for Identifier<K> {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.inner)
        }
    }

    impl<K> From<Uuid> for Identifier<K> {
        fn from(value: Uuid) -> Self {
            Identifier {
                inner: value,
                _kind: PhantomData,
            }
        }
    }

    impl<K> Identifier<K> {
        pub fn new() -> Self {
            Self {
                inner: Uuid::now_v7(),
                _kind: PhantomData,
            }
        }

        pub fn into_string(self) -> String {
            format!("{}", self.inner)
        }
    }

    impl<K> FromStr for Identifier<K> {
        type Err = <Uuid as FromStr>::Err;

        fn from_str(s: &str) -> Result<Self, Self::Err> {
            Ok(Self {
                inner: Uuid::from_str(s)?,
                _kind: PhantomData,
            })
        }
    }

    impl<K> Default for Identifier<K> {
        fn default() -> Self {
            Self::new()
        }
    }
}

impl From<QueryIdentifier> for common::QueryId {
    fn from(value: QueryIdentifier) -> Self {
        common::QueryId {
            query_id: value.into_string(),
        }
    }
}

impl TryFrom<&common::QueryId> for QueryIdentifier {
    type Error = Status;

    fn try_from(value: &common::QueryId) -> Result<Self, Self::Error> {
        parse_field(&value.query_id, "query_id")
    }
}

impl TryFrom<common::QueryId> for QueryIdentifier {
    type Error = Status;

    fn try_from(value: common::QueryId) -> Result<Self, Self::Error> {
        Self::try_from(&value)
    }
}

/// Every message carries its query id as an optional `query_id` field.
impl TryFrom<Option<common::QueryId>> for QueryIdentifier {
    type Error = Status;

    fn try_from(value: Option<common::QueryId>) -> Result<Self, Self::Error> {
        required(value, "query_id")?.try_into()
    }
}

/// Rejects a request that left out a message field the server can't do without.
pub fn required<T>(value: Option<T>, field: &str) -> Result<T, Status> {
    value.ok_or_else(|| Status::invalid_argument(format!("missing {field}")))
}

/// Rejects a request whose field doesn't parse, without echoing the value back.
pub fn parse_field<T: FromStr>(value: &str, field: &str) -> Result<T, Status> {
    value
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid {field}")))
}

pub trait TryMapRequest<P> {
    /// A body that doesn't convert is the caller's fault, so it is rejected as is.
    fn try_map<T: TryFrom<P, Error = Status>>(self) -> Result<tonic::Request<T>, Status>;
}

impl<P> TryMapRequest<P> for tonic::Request<P> {
    fn try_map<T: TryFrom<P, Error = Status>>(self) -> Result<tonic::Request<T>, Status> {
        let (metadata, extensions, body) = self.into_parts();
        Ok(tonic::Request::from_parts(
            metadata,
            extensions,
            T::try_from(body)?,
        ))
    }
}

pub trait TryIntoInner<P> {
    /// A body that doesn't convert means our own server is broken, so it is reported.
    fn try_into_inner<T: TryFrom<P, Error = Status>>(self) -> Result<T, Status>;
}

impl<P> TryIntoInner<P> for tonic::Response<P> {
    fn try_into_inner<T: TryFrom<P, Error = Status>>(self) -> Result<T, Status> {
        T::try_from(self.into_inner()).map_err(|error| {
            polars_telemetry::exception!(
                error_type: "invalid_response",
                error: error,
                response = std::any::type_name::<P>(),
                "Server sent an invalid response"
            );
            Status::internal("server sent an invalid response")
        })
    }
}
