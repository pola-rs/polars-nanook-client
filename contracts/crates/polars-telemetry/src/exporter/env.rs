use opentelemetry_otlp::tonic_types::transport::ClientTlsConfig;
use opentelemetry_otlp::{ExporterBuildError, LogExporter, SpanExporter, WithTonicConfig};
use tracing::warn;

fn sdk_disabled() -> bool {
    let value = std::env::var("OTEL_SDK_DISABLED").unwrap_or_default();
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => true,
        "false" | "" => false,
        _ => {
            warn!(
                variable = "OTEL_SDK_DISABLED",
                value, "Invalid boolean, treating it as false"
            );
            false
        },
    }
}

fn exporter_enabled(signal: &str) -> bool {
    let variable = format!("OTEL_{signal}_EXPORTER");
    let mut enabled = true;
    for exporter in std::env::var(&variable)
        .unwrap_or_default()
        .split(',')
        .map(|e| e.trim().to_ascii_lowercase())
    {
        match exporter.as_str() {
            "none" => enabled = false,
            "otlp" | "" => {},
            _ => warn!(
                exporter,
                variable, "Unsupported OpenTelemetry exporter, ignoring it"
            ),
        }
    }
    enabled
}

fn settings(signal: &str, name: &str) -> impl Iterator<Item = String> {
    [
        format!("OTEL_EXPORTER_OTLP_{signal}_{name}"),
        format!("OTEL_EXPORTER_OTLP_{name}"),
    ]
    .into_iter()
    .filter_map(|key| std::env::var(key).ok().filter(|value| !value.is_empty()))
}

fn grpc_over_tls(signal: &str) -> bool {
    let grpc = settings(signal, "PROTOCOL")
        .map(|value| value.to_ascii_lowercase())
        .find(|value| value == "grpc" || value == "http/protobuf")
        .is_some_and(|value| value == "grpc");
    let insecure = settings(signal, "INSECURE")
        .next()
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    grpc && settings(signal, "ENDPOINT").next().is_some_and(|endpoint| {
        match endpoint.split_once("://") {
            Some((scheme, _)) if !scheme.contains(['/', '?', '#']) => {
                scheme.eq_ignore_ascii_case("https")
            },
            _ => !insecure,
        }
    })
}

// tonic's automatic TLS has no trust roots: https://github.com/open-telemetry/opentelemetry-rust/issues/2008
fn native_roots() -> ClientTlsConfig {
    ClientTlsConfig::new().with_native_roots()
}

fn signal_exporter<T>(signal: &str, build: fn(bool) -> Result<T, ExporterBuildError>) -> Option<T> {
    if !exporter_enabled(signal) || settings(signal, "ENDPOINT").next().is_none() {
        return None;
    }
    build(grpc_over_tls(signal))
        .inspect_err(|e| {
            warn!(
                error = e as &dyn std::error::Error,
                signal, "Error building the OTLP exporter"
            )
        })
        .ok()
}

pub fn exporters() -> (Option<SpanExporter>, Option<LogExporter>) {
    if sdk_disabled() {
        return (None, None);
    }
    (
        signal_exporter("TRACES", |tls| match tls {
            true => SpanExporter::builder()
                .with_tonic()
                .with_tls_config(native_roots())
                .build(),
            false => SpanExporter::builder().build(),
        }),
        signal_exporter("LOGS", |tls| match tls {
            true => LogExporter::builder()
                .with_tonic()
                .with_tls_config(native_roots())
                .build(),
            false => LogExporter::builder().build(),
        }),
    )
}
