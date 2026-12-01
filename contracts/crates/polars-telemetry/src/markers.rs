use std::error::Error;
use std::sync::Arc;

#[derive(Clone)]
pub enum ErrorReport {
    Handled,
    Fault {
        error: Arc<dyn Error + Send + Sync>,
        exception_type: &'static str,
    },
}
