use std::any::Any;
use std::error::Error;
use std::panic::PanicHookInfo;
use std::sync::Once;

// Panics are reported as exceptions here and nowhere else. The catch_panic layers in
// polars-grpc-error and polars-rest and the background JobTicker count on this and don't
// report the panic again.
pub fn install_panic_hook() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let default_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic_info| {
            report_panic(panic_info);
            default_hook(panic_info);
        }));
    });
}

pub fn payload_str(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .map(|s| &**s)
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic payload")
}

fn report_panic(panic_info: &PanicHookInfo<'_>) {
    let error: Box<dyn Error + Send + Sync> = payload_str(panic_info.payload()).into();
    let location = panic_info.location();
    crate::exception!(
        error_type: "panic",
        exception_type: "panic",
        error: *error,
        code.file.path = location.map(|l| l.file()),
        code.line.number = location.map(|l| l.line()),
        "A panic occurred"
    );
}
