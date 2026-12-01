mod exception;
#[cfg(feature = "exporter")]
pub mod exporter;
#[cfg(feature = "grpc")]
pub mod grpc;
mod grpc_code;
#[cfg(any(feature = "http-client", feature = "http-server"))]
mod http_attributes;
#[cfg(feature = "http-client")]
pub mod http_client;
#[cfg(feature = "http-server")]
pub mod http_server;
mod markers;
mod panic_hook;
#[cfg(any(feature = "http-client", feature = "http-server"))]
mod redact;
#[cfg(feature = "subscriber")]
pub mod subscriber;

pub use exception::{
    ERROR_TYPE, EXCEPTION_MESSAGE, EXCEPTION_STACKTRACE, EXCEPTION_TYPE, ExceptionSource,
    is_exception, record_error,
};
pub use grpc_code::is_server_fault;
pub use markers::ErrorReport;
pub use panic_hook::{install_panic_hook, payload_str};
#[doc(hidden)]
pub use tracing as __tracing;

pub const COMPONENT: &str = "polars.nanook.component";
