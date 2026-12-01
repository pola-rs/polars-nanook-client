use opentelemetry::global;
use opentelemetry_http::HeaderInjector;
use opentelemetry_semantic_conventions::trace::{
    HTTP_REQUEST_METHOD, HTTP_REQUEST_METHOD_ORIGINAL, HTTP_REQUEST_RESEND_COUNT,
    HTTP_RESPONSE_STATUS_CODE, NETWORK_PEER_ADDRESS, NETWORK_PEER_PORT, NETWORK_PROTOCOL_VERSION,
    SERVER_ADDRESS, SERVER_PORT, URL_FULL, URL_SCHEME,
};
use reqwest_middleware::reqwest::{Request, Response};
use reqwest_middleware::{Error, Middleware, Next};
use tracing::field::{Empty, display};
use tracing::{Instrument as _, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::http_attributes::{request_method, span_method};
use crate::redact::redact_url;

const SERVER_SERVICE_NAME: &str = "server.service.name";

#[derive(Clone)]
struct ResendCount(u32);

#[derive(Default)]
pub struct TracingMiddleware {
    server_service_name: Option<&'static str>,
    propagate: bool,
}

impl TracingMiddleware {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn server_service_name(mut self, name: &'static str) -> Self {
        self.server_service_name = Some(name);
        self
    }

    pub fn propagate(mut self) -> Self {
        self.propagate = true;
        self
    }

    fn span(&self, method: &http::Method, url: &url::Url, resend_count: u32) -> Span {
        let (method, method_original) = request_method(method);
        tracing::info_span!(
            "http_request",
            "otel.kind" = "client",
            "otel.name" = span_method(method),
            { SERVER_SERVICE_NAME } = self.server_service_name,
            { HTTP_REQUEST_METHOD } = method,
            { HTTP_REQUEST_METHOD_ORIGINAL } = method_original,
            { HTTP_REQUEST_RESEND_COUNT } = (resend_count > 0).then_some(resend_count),
            { URL_FULL } = redact_url(url).as_str(),
            { URL_SCHEME } = url.scheme(),
            { SERVER_ADDRESS } = url.host_str(),
            { SERVER_PORT } = url.port_or_known_default(),
            { HTTP_RESPONSE_STATUS_CODE } = Empty,
            { NETWORK_PROTOCOL_VERSION } = Empty,
            { NETWORK_PEER_ADDRESS } = Empty,
            { NETWORK_PEER_PORT } = Empty,
        )
    }

    fn inject(&self, span: &Span, headers: &mut http::HeaderMap) {
        if !self.propagate {
            return;
        }
        let context = span.context();
        global::get_text_map_propagator(|propagator| {
            propagator.inject_context(&context, &mut HeaderInjector(headers))
        });
    }
}

fn protocol_version(version: http::Version) -> Option<&'static str> {
    match version {
        http::Version::HTTP_09 => Some("0.9"),
        http::Version::HTTP_10 => Some("1.0"),
        http::Version::HTTP_11 => Some("1.1"),
        http::Version::HTTP_2 => Some("2"),
        http::Version::HTTP_3 => Some("3"),
        _ => None,
    }
}

fn on_response(span: &Span, response: &Response) {
    let status = response.status();
    span.record(HTTP_RESPONSE_STATUS_CODE, status.as_u16());
    span.record(
        NETWORK_PROTOCOL_VERSION,
        protocol_version(response.version()),
    );
    if let Some(peer) = response.remote_addr() {
        span.record(NETWORK_PEER_ADDRESS, display(peer.ip()));
        span.record(NETWORK_PEER_PORT, peer.port());
    }
    if status.is_client_error() || status.is_server_error() {
        crate::record_error(span, status.as_str(), "");
    }
}

fn on_error(span: &Span, error: &Error) {
    let (source, exception_type, timeout): (&(dyn std::error::Error + 'static), _, _) = match error
    {
        Error::Reqwest(e) => (e, std::any::type_name_of_val(e), e.is_timeout()),
        Error::Middleware(e) => (&**e, std::any::type_name_of_val(e), false),
    };
    let error_type = if timeout { "timeout" } else { exception_type };
    let message = std::iter::successors(Some(source), |e| e.source())
        .map(|e| {
            let message = e.to_string();
            match e
                .downcast_ref::<reqwest_middleware::reqwest::Error>()
                .and_then(|e| e.url())
            {
                Some(url) => message.replace(url.as_str(), redact_url(url).as_str()),
                None => message,
            }
        })
        .collect::<Vec<_>>()
        .join(": ");
    let error: Box<dyn std::error::Error + Send + Sync> = message.as_str().into();
    span.in_scope(|| {
        tracing::event!(
            name: "http.client.request.exception",
            tracing::Level::WARN,
            { crate::ERROR_TYPE } = error_type,
            { crate::EXCEPTION_TYPE } = exception_type,
            error = &*error as &(dyn std::error::Error + 'static),
            "HTTP request failed"
        )
    });
    crate::record_error(span, error_type, &message);
}

#[async_trait::async_trait]
impl Middleware for TracingMiddleware {
    async fn handle(
        &self,
        mut req: Request,
        extensions: &mut http::Extensions,
        next: Next<'_>,
    ) -> reqwest_middleware::Result<Response> {
        let resend_count = extensions.get::<ResendCount>().map_or(0, |count| count.0);
        extensions.insert(ResendCount(resend_count + 1));
        let span = self.span(req.method(), req.url(), resend_count);
        self.inject(&span, req.headers_mut());

        let result = next.run(req, extensions).instrument(span.clone()).await;
        match &result {
            Ok(response) => on_response(&span, response),
            Err(error) => on_error(&span, error),
        }
        result
    }
}
