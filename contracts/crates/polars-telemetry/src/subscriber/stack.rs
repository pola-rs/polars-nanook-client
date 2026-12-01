use std::any::TypeId;
use std::sync::OnceLock;

use opentelemetry::propagation::TextMapCompositePropagator;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{Key, KeyValue, global};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::{LoggerProviderBuilder, SdkLoggerProvider};
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::trace::{
    BatchSpanProcessor, SdkTracer, SdkTracerProvider, SpanProcessor, TracerProviderBuilder,
};
use opentelemetry_semantic_conventions::resource::{SERVICE_INSTANCE_ID, SERVICE_NAME};
use otel_log_bridge::OpenTelemetryTracingBridge;
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber, span};
use tracing_log::NormalizeEvent;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::{Context, Filter};
use tracing_subscriber::registry::{Extensions, LookupSpan};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use super::{ExceptionLayer, otel_layer};
use crate::exporter::exporters;

// https://github.com/open-telemetry/opentelemetry-rust/issues/2877
const BRIDGE_NOISE: [&str; 5] = [
    "hyper",
    "h2",
    "tonic::transport::channel",
    "tower::buffer",
    "reqwest",
];

fn is_noise(target: &str) -> bool {
    BRIDGE_NOISE.iter().any(|noise| target.starts_with(noise))
}

struct NoiseFilter;

impl<S> Filter<S> for NoiseFilter {
    fn enabled(&self, meta: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        meta.target() == "log" || !is_noise(meta.target())
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        if meta.target() == "log" {
            Interest::sometimes()
        } else if is_noise(meta.target()) {
            Interest::never()
        } else {
            Interest::always()
        }
    }

    fn event_enabled(&self, event: &Event<'_>, _: &Context<'_, S>) -> bool {
        event
            .normalized_metadata()
            .is_none_or(|meta| !is_noise(meta.target()))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExceptionSignal {
    #[default]
    SpanEvents,
    Logs,
    Dup,
}

impl ExceptionSignal {
    fn from_env() -> Self {
        match std::env::var("OTEL_SEMCONV_EXCEPTION_SIGNAL_OPT_IN").as_deref() {
            Ok("logs") => Self::Logs,
            Ok("logs/dup") => Self::Dup,
            _ => Self::SpanEvents,
        }
    }
}

type NewSpanContext = fn(&Extensions<'_>) -> Option<opentelemetry::Context>;

#[derive(Default)]
pub struct StackBuilder {
    tracer: Option<SdkTracer>,
    new_span_context: Option<NewSpanContext>,
    logger: Option<SdkLoggerProvider>,
    signal: ExceptionSignal,
}

impl StackBuilder {
    pub fn tracer(self, tracer: Option<SdkTracer>) -> Self {
        Self { tracer, ..self }
    }

    pub fn new_span_context(self, new_span_context: NewSpanContext) -> Self {
        Self {
            new_span_context: Some(new_span_context),
            ..self
        }
    }

    pub fn logs(self, logger: Option<&SdkLoggerProvider>) -> Self {
        Self {
            logger: logger.cloned(),
            ..self
        }
    }

    pub fn signal(self, signal: ExceptionSignal) -> Self {
        Self { signal, ..self }
    }

    pub fn build<S>(self) -> impl Layer<S> + Send + Sync + 'static
    where
        S: Subscriber + for<'a> LookupSpan<'a> + Send + Sync + 'static,
    {
        let bridge = self.logger.map(|provider| {
            OpenTelemetryTracingBridge::new(&provider)
                .with_exception_records(self.signal != ExceptionSignal::SpanEvents)
                .with_filter(NoiseFilter)
        });
        let otel = self.tracer.map(|tracer| {
            WithNewSpanContext {
                inner: otel_layer().with_tracer(tracer),
                context: self.new_span_context.unwrap_or(|_| None),
            }
            .with_filter(filter_fn(|meta| meta.is_span()))
        });
        ExceptionLayer::new(bridge, self.signal != ExceptionSignal::Logs).and_then(otel)
    }
}

struct WithNewSpanContext<S> {
    inner: OpenTelemetryLayer<S, SdkTracer>,
    context: NewSpanContext,
}

impl<S> Layer<S> for WithNewSpanContext<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        let cx = ctx
            .span(id)
            .and_then(|span| (self.context)(&span.extensions()));
        let _guard = cx.map(opentelemetry::Context::attach);
        self.inner.on_new_span(attrs, id, ctx);
    }

    fn on_enter(&self, id: &span::Id, ctx: Context<'_, S>) {
        self.inner.on_enter(id, ctx);
    }

    fn on_exit(&self, id: &span::Id, ctx: Context<'_, S>) {
        self.inner.on_exit(id, ctx);
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, S>) {
        self.inner.on_record(id, values, ctx);
    }

    fn on_follows_from(&self, id: &span::Id, follows: &span::Id, ctx: Context<'_, S>) {
        self.inner.on_follows_from(id, follows, ctx);
    }

    fn on_close(&self, id: span::Id, ctx: Context<'_, S>) {
        self.inner.on_close(id, ctx);
    }

    unsafe fn downcast_raw(&self, id: TypeId) -> Option<*const ()> {
        unsafe { self.inner.downcast_raw(id) }
    }
}

pub fn resource(service_name: &'static str, instance_id: Option<String>) -> Resource {
    let unnamed = Resource::builder()
        .build()
        .get(&Key::from_static_str(SERVICE_NAME))
        .is_none_or(|name| name.as_str().starts_with("unknown_service"));
    Resource::builder()
        .with_attributes(unnamed.then(|| KeyValue::new(SERVICE_NAME, service_name)))
        .with_attributes(instance_id.map(|id| KeyValue::new(SERVICE_INSTANCE_ID, id)))
        .build()
}

pub fn log_filter(default: &str) -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default))
}

pub struct Telemetry {
    pub tracer: SdkTracerProvider,
    pub logger: Option<SdkLoggerProvider>,
}

impl Telemetry {
    pub fn new<P: SpanProcessor + 'static>(
        resource: Resource,
        tracer: TracerProviderBuilder,
        logger: LoggerProviderBuilder,
        customer_spans: impl FnOnce(BatchSpanProcessor) -> P,
    ) -> Self {
        let (spans, logs) = exporters();
        let tracer = match spans {
            Some(exporter) => tracer.with_span_processor(customer_spans(
                BatchSpanProcessor::builder(exporter).build(),
            )),
            None => tracer,
        };
        Self {
            tracer: tracer.with_resource(resource.clone()).build(),
            logger: logs.map(|exporter| {
                logger
                    .with_resource(resource)
                    .with_batch_exporter(exporter)
                    .build()
            }),
        }
    }

    pub fn stack(&self, tracer_name: &'static str) -> StackBuilder {
        StackBuilder::default()
            .tracer(Some(self.tracer.tracer(tracer_name)))
            .logs(self.logger.as_ref())
            .signal(ExceptionSignal::from_env())
    }
}

static TELEMETRY: OnceLock<Telemetry> = OnceLock::new();

pub fn init<S>(
    tracer_name: &'static str,
    mut subscriber: impl FnMut(StackBuilder) -> S,
    telemetry: impl FnOnce() -> Telemetry,
) where
    S: Subscriber + Send + Sync + 'static,
{
    let telemetry =
        tracing::subscriber::with_default(subscriber(StackBuilder::default()), telemetry);
    subscriber(telemetry.stack(tracer_name)).init();
    global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
        Box::new(TraceContextPropagator::new()),
        Box::new(BaggagePropagator::new()),
    ]));
    let _ = TELEMETRY.set(telemetry);
}

pub struct ShutdownGuard;

impl Drop for ShutdownGuard {
    fn drop(&mut self) {
        if let Some(telemetry) = TELEMETRY.get() {
            let _ = telemetry.tracer.shutdown();
            if let Some(logger) = &telemetry.logger {
                let _ = logger.shutdown();
            }
        }
    }
}
