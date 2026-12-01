use std::error::Error;

use opentelemetry::trace::Status;
pub use opentelemetry_semantic_conventions::attribute::{
    ERROR_TYPE, EXCEPTION_MESSAGE, EXCEPTION_STACKTRACE, EXCEPTION_TYPE,
};
use tracing::Metadata;
use tracing_opentelemetry::OpenTelemetrySpanExt;

pub fn is_exception(meta: &Metadata<'_>) -> bool {
    meta.fields().field(EXCEPTION_TYPE).is_some()
}

pub trait ExceptionSource {
    fn exception_error(&self) -> &(dyn Error + 'static);
    fn exception_type(&self) -> Option<&'static str>;
}

impl<E: Error + 'static> ExceptionSource for E {
    fn exception_error(&self) -> &(dyn Error + 'static) {
        self
    }

    fn exception_type(&self) -> Option<&'static str> {
        Some(std::any::type_name::<E>())
    }
}

impl ExceptionSource for dyn Error + 'static {
    fn exception_error(&self) -> &(dyn Error + 'static) {
        self
    }

    fn exception_type(&self) -> Option<&'static str> {
        None
    }
}

impl ExceptionSource for dyn Error + Send + Sync + 'static {
    fn exception_error(&self) -> &(dyn Error + 'static) {
        self
    }

    fn exception_type(&self) -> Option<&'static str> {
        None
    }
}

pub fn record_error(span: &tracing::Span, error_type: &str, description: &str) {
    #[cfg(feature = "subscriber")]
    if crate::subscriber::defer_error(span, error_type, description) {
        return;
    }
    span.set_attribute(ERROR_TYPE, error_type.to_owned());
    span.set_status(Status::error(description.to_owned()));
}

#[macro_export]
macro_rules! exception {
    ($(name: $name:literal,)? $(level: $level:ident,)? error_type: $ty:expr, $(exception_type: $ety:expr,)? error: $err:expr, $($arg:tt)+) => {{
        let error = &$err;
        $crate::__tracing::event!(
            name: $crate::__exception_name!($($name)?),
            $crate::__exception_level!($($level)?),
            { $crate::ERROR_TYPE } = $ty,
            { $crate::EXCEPTION_TYPE } = $crate::__exception_type!(error $(, $ety)?),
            { $crate::EXCEPTION_STACKTRACE } = %::std::backtrace::Backtrace::force_capture(),
            error = $crate::ExceptionSource::exception_error(error),
            $($arg)+
        )
    }};
}

#[doc(hidden)]
#[macro_export]
macro_rules! __exception_name {
    () => {
        "exception"
    };
    ($name:literal) => {
        $name
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __exception_level {
    () => {
        $crate::__tracing::Level::ERROR
    };
    (WARN) => {
        $crate::__tracing::Level::WARN
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __exception_type {
    ($error:ident) => {
        $crate::ExceptionSource::exception_type($error)
    };
    ($error:ident, $ty:expr) => {
        $ty
    };
}
