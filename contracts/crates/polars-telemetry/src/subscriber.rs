use std::any::TypeId;
use std::error::Error;
use std::fmt;
use std::sync::OnceLock;

use opentelemetry::KeyValue;
use opentelemetry::trace::noop::NoopTracer;
use opentelemetry::trace::{Status, TraceContextExt};
use tracing::dispatcher::WeakDispatch;
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber, span};
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::{ExtensionsMut, LookupSpan, Registry};

use crate::{ERROR_TYPE, EXCEPTION_MESSAGE, EXCEPTION_STACKTRACE, EXCEPTION_TYPE, is_exception};

mod stack;
pub use stack::{
    ExceptionSignal, ShutdownGuard, StackBuilder, Telemetry, init, log_filter, resource,
};

fn otel_layer<S>() -> OpenTelemetryLayer<S, NoopTracer>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    tracing_opentelemetry::layer()
        .with_error_events_to_exceptions(false)
        .with_error_events_to_status(false)
        .with_error_records_to_exceptions(false)
}

pub(crate) fn defer_error(span: &tracing::Span, error_type: &str, description: &str) -> bool {
    let deferred = span.with_subscriber(|(id, dispatch)| {
        let data = dispatch.downcast_ref::<Registry>()?.span(id)?;
        let ext = &mut data.extensions_mut();
        dispatch.is::<DefersErrors>().then(|| {
            let (error_type, description) = (error_type.to_owned(), description.to_owned());
            record(ext, Source::Transport, Some(error_type), Some(description));
        })
    });
    deferred.flatten().is_some()
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    ErrorEvent,
    Exception,
    Transport,
}

#[derive(Default)]
struct SpanError {
    error_type: Option<(Source, String)>,
    description: Option<String>,
}

fn record(
    ext: &mut ExtensionsMut<'_>,
    source: Source,
    error_type: Option<String>,
    description: Option<String>,
) {
    let mut error = ext.remove::<SpanError>().unwrap_or_default();
    if let Some(error_type) = error_type
        && error.error_type.as_ref().is_none_or(|(s, _)| source > *s)
    {
        error.error_type = Some((source, error_type));
    }
    error.description = error.description.or(description);
    ext.insert(error);
}

#[derive(Default)]
struct ExceptionFields {
    error_type: Option<String>,
    exception_type: Option<String>,
    error: Option<String>,
    stacktrace: Option<String>,
}

impl Visit for ExceptionFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_debug(field, &format_args!("{value}"));
    }

    fn record_error(&mut self, _field: &Field, value: &(dyn Error + 'static)) {
        if self.error.is_none() {
            let chain: Vec<_> = std::iter::successors(Some(value), |&e| e.source())
                .map(ToString::to_string)
                .collect();
            self.error = Some(chain.join(": "));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let slot = match field.name() {
            ERROR_TYPE => &mut self.error_type,
            EXCEPTION_TYPE => &mut self.exception_type,
            EXCEPTION_STACKTRACE => &mut self.stacktrace,
            _ => return,
        };
        *slot = Some(format!("{value:?}"));
    }
}

struct DefersErrors;

struct ExceptionLayer<L> {
    dispatch: OnceLock<WeakDispatch>,
    inner: Option<L>,
    span_events: bool,
}

impl<L> ExceptionLayer<L> {
    fn new(inner: Option<L>, span_events: bool) -> Self {
        Self {
            dispatch: OnceLock::new(),
            inner,
            span_events,
        }
    }

    fn dispatch(&self) -> Option<Dispatch> {
        self.dispatch.get().and_then(WeakDispatch::upgrade)
    }

    fn track_event<S>(
        &self,
        event: &Event<'_>,
        ctx: &Context<'_, S>,
    ) -> Option<opentelemetry::Context>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let meta = event.metadata();
        let exception = is_exception(meta);
        let error = *meta.level() == Level::ERROR;
        if !exception && !error && self.inner.is_none() {
            return None;
        }
        let dispatch = self.dispatch()?;
        let (span, cx) = ctx.event_scope(event)?.find_map(|s| {
            tracing_opentelemetry::get_otel_context(&s.id(), &dispatch).map(|cx| (s, cx))
        })?;
        if exception {
            self.report_exception(event, &mut span.extensions_mut(), &cx, error);
        } else if error {
            let other = Some("_OTHER".to_owned());
            record(&mut span.extensions_mut(), Source::ErrorEvent, other, None);
        }
        Some(cx)
    }

    fn close_span<S>(&self, id: &span::Id, ctx: &Context<'_, S>)
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let Some(error) = ctx
            .span(id)
            .and_then(|span| span.extensions_mut().remove::<SpanError>())
        else {
            return;
        };
        let Some(cx) = self
            .dispatch()
            .and_then(|dispatch| tracing_opentelemetry::get_otel_context(id, &dispatch))
        else {
            return;
        };
        let span = cx.span();
        if let Some((_, error_type)) = error.error_type {
            span.set_attribute(KeyValue::new(ERROR_TYPE, error_type));
        }
        span.set_status(Status::error(error.description.unwrap_or_default()));
    }

    fn report_exception(
        &self,
        event: &Event<'_>,
        ext: &mut ExtensionsMut<'_>,
        cx: &opentelemetry::Context,
        error: bool,
    ) {
        let mut fields = ExceptionFields::default();
        event.record(&mut fields);
        let message = fields.error.unwrap_or_default();
        if self.span_events {
            let attributes = [
                Some(KeyValue::new(EXCEPTION_MESSAGE, message.clone())),
                fields
                    .exception_type
                    .map(|t| KeyValue::new(EXCEPTION_TYPE, t)),
                fields
                    .stacktrace
                    .map(|s| KeyValue::new(EXCEPTION_STACKTRACE, s)),
            ];
            cx.span()
                .add_event("exception", attributes.into_iter().flatten().collect());
        }
        if error {
            record(ext, Source::Exception, fields.error_type, Some(message));
        }
    }
}

impl<S, L> Layer<S> for ExceptionLayer<L>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    L: Layer<S>,
{
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        let _ = self.dispatch.set(dispatch.downgrade());
        self.inner.on_register_dispatch(dispatch);
    }

    fn on_layer(&mut self, subscriber: &mut S) {
        self.inner.on_layer(subscriber);
    }

    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        self.inner.register_callsite(metadata)
    }

    fn enabled(&self, metadata: &Metadata<'_>, ctx: Context<'_, S>) -> bool {
        self.inner.enabled(metadata, ctx)
    }

    fn event_enabled(&self, event: &Event<'_>, ctx: Context<'_, S>) -> bool {
        self.inner.event_enabled(event, ctx)
    }

    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        self.inner.on_new_span(attrs, id, ctx);
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, S>) {
        self.inner.on_record(id, values, ctx);
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let cx = self.track_event(event, &ctx);
        match cx {
            Some(cx) if !opentelemetry::Context::is_current_telemetry_suppressed() => {
                let _guard = cx.attach();
                self.inner.on_event(event, ctx);
            },
            _ => self.inner.on_event(event, ctx),
        }
    }

    fn on_close(&self, id: span::Id, ctx: Context<'_, S>) {
        self.close_span(&id, &ctx);
        self.inner.on_close(id, ctx);
    }

    unsafe fn downcast_raw(&self, id: TypeId) -> Option<*const ()> {
        if id == TypeId::of::<Self>() || id == TypeId::of::<DefersErrors>() {
            Some(self as *const Self as *const ())
        } else {
            let inner = self.inner.as_ref()?;
            unsafe { inner.downcast_raw(id) }
        }
    }
}
