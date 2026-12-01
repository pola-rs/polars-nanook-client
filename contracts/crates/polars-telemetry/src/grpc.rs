use std::error::Error;
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use opentelemetry::baggage::{Baggage, BaggageExt, BaggageMetadata};
use opentelemetry::propagation::Extractor;
use opentelemetry::{Key, StringValue};
use opentelemetry_http::{HeaderExtractor, HeaderInjector};
use opentelemetry_semantic_conventions::attribute::{RPC_METHOD, RPC_SYSTEM_NAME};
use opentelemetry_semantic_conventions::trace::{
    CLIENT_ADDRESS, CLIENT_PORT, NETWORK_PEER_ADDRESS, NETWORK_PEER_PORT, NETWORK_TRANSPORT,
    SERVER_ADDRESS, SERVER_PORT,
};
use tonic::Code;
use tonic::body::Body;
use tonic::codegen::{Bytes, StdError};
use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
use tower::Layer;
use tracing::field::Empty;
use tracing::{Instrument, Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::{ErrorReport, is_server_fault};

const RPC_STATUS_CODE: &str = "rpc.status_code";

type BaggageFn = Arc<dyn Fn(&Span) -> Option<Baggage> + Send + Sync>;
type Server = Option<(Arc<str>, Option<u16>)>;

pub trait BaggageProvider: Send + Sync {
    type Output: Into<Baggage>;

    fn get_baggage(&self, span: &Span) -> Option<Self::Output>;
}

#[derive(Clone)]
pub struct OtelService<S> {
    is_server: bool,
    server: Server,
    component: Option<&'static str>,
    inner: S,
    extra_baggage: Option<BaggageFn>,
}

impl<S: Debug> std::fmt::Debug for OtelService<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtelService")
            .field("is_server", &self.is_server)
            .field("server", &self.server)
            .field("component", &self.component)
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct OtelLayer {
    is_server: bool,
    server: Server,
    component: Option<&'static str>,
    extra_baggage: Option<BaggageFn>,
}

impl OtelLayer {
    pub fn client(target: &http::Uri) -> Self {
        let port = target.port_u16().or(match target.scheme_str() {
            Some("https") => Some(443),
            Some("http") => Some(80),
            _ => None,
        });
        Self {
            is_server: false,
            server: target
                .host()
                .map(|host| (host.trim_matches(['[', ']']).into(), port)),
            component: None,
            extra_baggage: None,
        }
    }
    pub fn server() -> Self {
        Self {
            is_server: true,
            server: None,
            component: None,
            extra_baggage: None,
        }
    }

    pub fn with_component(self, component: &'static str) -> Self {
        Self {
            component: Some(component),
            ..self
        }
    }

    pub fn with_baggage<P: BaggageProvider + 'static>(self, p: P) -> Self {
        Self {
            extra_baggage: Some(Arc::new(move |span| p.get_baggage(span).map(Into::into))),
            ..self
        }
    }
}

impl<S> Layer<S> for OtelLayer {
    type Service = OtelService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        OtelService {
            is_server: self.is_server,
            server: self.server.clone(),
            component: self.component,
            extra_baggage: self.extra_baggage.clone(),
            inner,
        }
    }
}

impl<S, ReqBody, ResBody> tower::Service<http::Request<ReqBody>> for OtelService<S>
where
    S: tower::Service<http::Request<ReqBody>, Response = http::Response<ResBody>>
        + Clone
        + Send
        + 'static,
    S::Error: Error + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: http_body::Body<Data = Bytes> + Send + 'static,
    ResBody::Error: Into<StdError>,
{
    type Response = http::Response<Body>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<ReqBody>) -> Self::Future {
        let current = tracing::Span::current();
        let parent_id = if self.is_server {
            // extracted later from baggage (text map propagator) if present
            None
        } else {
            current.id()
        };
        let method = full_method(request.uri().path());
        let (host, port) = match &self.server {
            Some((address, port)) => (Some(&**address), *port),
            None => {
                let host = request.uri().host();
                let port = host.and(match request.headers().get("X-Forwarded-Port") {
                    Some(port) => port.to_str().ok().and_then(|port| port.parse::<u16>().ok()),
                    None => request.uri().port_u16(),
                });
                (host, port)
            },
        };
        let ext = request.extensions();
        let connect_info = ext
            .get::<TlsConnectInfo<TcpConnectInfo>>()
            .map(|v| v.get_ref())
            .or_else(|| ext.get::<TcpConnectInfo>());
        let remote = connect_info.and_then(TcpConnectInfo::remote_addr);
        let span = info_span! {
            parent: parent_id,
            "RPC request",
            "otel.name" = method.unwrap_or("grpc"),
            "otel.kind" = if self.is_server { "server" } else { "client" },
            { crate::COMPONENT } = self.component,
            {RPC_SYSTEM_NAME} = "grpc",
            {RPC_METHOD} = method.unwrap_or("_OTHER"),
            {RPC_STATUS_CODE} = Empty,
            {SERVER_ADDRESS} = host,
            {SERVER_PORT} = port,
            {NETWORK_TRANSPORT} = connect_info.map(|_| "tcp"),
            {CLIENT_ADDRESS} = remote.map(|a| display(a.ip())),
            {CLIENT_PORT} = remote.map(|a| a.port()),
            {NETWORK_PEER_ADDRESS} = remote.map(|a| display(a.ip())),
            {NETWORK_PEER_PORT} = remote.map(|a| a.port()),
        };
        opentelemetry::global::get_text_map_propagator(|p| {
            let extractor = HeaderExtractor(request.headers());
            if p.fields().any(|field| extractor.get(field).is_some()) {
                let ctx = p.extract_with_context(&current.context(), &extractor);
                if let Err(e) = span.set_parent(ctx) {
                    tracing::warn!("unable to set span parent: {e}")
                }
            } else {
                let context = span.context();
                let clone_kv =
                    |(k, v): (&Key, &(StringValue, BaggageMetadata))| (k.clone(), v.clone());
                let mut baggage = Vec::new();
                if let Some(b) = self.extra_baggage.as_ref().and_then(|f| f(&current)) {
                    baggage.extend(b.iter().map(clone_kv));
                }

                let context = context.with_baggage(
                    context
                        .baggage()
                        .iter()
                        .map(clone_kv)
                        .chain(baggage)
                        .collect::<Baggage>(),
                );
                p.inject_context(&context, &mut HeaderInjector(request.headers_mut()));
            }
        });

        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let is_server = self.is_server;
        Box::pin(
            async move {
                match inner.call(request).await {
                    Ok(response) => Ok(on_response(response, Span::current(), is_server)),
                    Err(error) => {
                        if !is_server {
                            on_client_error(&error);
                        }
                        Err(error)
                    },
                }
            }
            .instrument(span),
        )
    }
}

fn full_method(path: &str) -> Option<&str> {
    let mut slashes = path.rmatch_indices('/');
    let (method_start, _) = slashes.next()?;
    if method_start == 0 {
        return None;
    }
    let service_start = slashes.next().map_or(0, |(i, _)| i + 1);
    Some(&path[service_start..])
}

fn http_status_code(status: http::StatusCode) -> Code {
    match status.as_u16() {
        400 => Code::Internal,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::Unimplemented,
        429 | 502 | 503 | 504 => Code::Unavailable,
        _ => Code::Unknown,
    }
}

fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

fn on_response<B>(response: http::Response<B>, span: Span, is_server: bool) -> http::Response<Body>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError>,
{
    let status = response
        .extensions()
        .get::<tonic::Status>()
        .cloned()
        .or_else(|| tonic::Status::from_header_map(response.headers()))
        .or_else(|| {
            let code = http_status_code(response.status());
            (response.status() != http::StatusCode::OK)
                .then(|| tonic::Status::new(code, code.description()))
        });
    let handled = matches!(response.extensions().get(), Some(ErrorReport::Handled));
    match status {
        Some(status) => on_status(&span, &status, is_server, handled),
        None => {
            return response.map(|body| {
                Body::new(TrailersBody {
                    inner: Body::new(body),
                    span: Some(span),
                    is_server,
                    handled,
                })
            });
        },
    }
    response.map(Body::new)
}

fn on_status(span: &Span, status: &tonic::Status, is_server: bool, handled: bool) {
    let code = status.code();
    span.record(RPC_STATUS_CODE, code_name(code));
    let failed = code != Code::Ok
        && (!is_server
            || matches!(
                code,
                Code::Unknown
                    | Code::DeadlineExceeded
                    | Code::Unimplemented
                    | Code::Internal
                    | Code::Unavailable
                    | Code::DataLoss
            ));
    if !failed {
        return;
    }
    let fallback: Box<dyn Error + Send + Sync> = status.message().into();
    let error = status.source().unwrap_or(&*fallback);
    let exception_type = std::any::type_name::<tonic::Status>();
    span.in_scope(|| {
        if !is_server {
            client_exception(code_name(code), exception_type, error);
        } else if is_server_fault(code) && !handled {
            crate::exception!(
                name: "rpc.server.call.exception",
                error_type: code_name(code),
                exception_type: exception_type,
                error: *error,
                "gRPC request failed"
            );
        }
    });
    crate::record_error(span, code_name(code), status.message());
}

fn on_client_error<E: Error + 'static>(error: &E) {
    let error_type = std::any::type_name::<E>();
    client_exception(error_type, error_type, error);
    crate::record_error(&Span::current(), error_type, &error.to_string());
}

fn client_exception(error_type: &str, exception_type: &str, error: &(dyn Error + 'static)) {
    tracing::event!(
        name: "rpc.client.call.exception",
        tracing::Level::WARN,
        { crate::ERROR_TYPE } = error_type,
        { crate::EXCEPTION_TYPE } = exception_type,
        error,
        "gRPC call failed"
    );
}

struct TrailersBody {
    inner: Body,
    span: Option<Span>,
    is_server: bool,
    handled: bool,
}

impl http_body::Body for TrailersBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, tonic::Status>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        let status = match &frame {
            Some(Ok(frame)) => frame
                .trailers_ref()
                .and_then(tonic::Status::from_header_map),
            Some(Err(status)) => Some(status.clone()),
            None => None,
        };
        if let Some(status) = status
            && let Some(span) = self.span.take()
        {
            on_status(&span, &status, self.is_server, self.handled);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}
