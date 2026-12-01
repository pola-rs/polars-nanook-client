use std::convert::Infallible;
use std::error::Error;
use std::fmt::Display;
use std::net::SocketAddr;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{ConnectInfo, MatchedPath, Request};
use axum::response::{IntoResponse, Response};
use http::header::{HOST, USER_AGENT};
use http::uri::Authority;
use http::{HeaderMap, HeaderName, StatusCode};
use opentelemetry::global;
use opentelemetry::trace::TraceContextExt;
use opentelemetry_http::HeaderExtractor;
use opentelemetry_semantic_conventions::trace::{
    CLIENT_ADDRESS, HTTP_REQUEST_METHOD, HTTP_REQUEST_METHOD_ORIGINAL, HTTP_RESPONSE_STATUS_CODE,
    HTTP_ROUTE, NETWORK_PEER_ADDRESS, NETWORK_PEER_PORT, SERVER_ADDRESS, SERVER_PORT, URL_PATH,
    URL_QUERY, URL_SCHEME, USER_AGENT_ORIGINAL,
};
use tower::layer::util::Stack;
use tower::{Layer, Service};
use tower_http::request_id::{MakeRequestUuid, SetRequestIdLayer};
use tower_http::trace::TraceLayer;
use tracing::field::Empty;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::ErrorReport;
use crate::http_attributes::{request_method, span_method};
use crate::redact::redact_query;

struct HttpSpanName<'a> {
    method: &'a str,
    path: Option<&'a MatchedPath>,
}

impl Display for HttpSpanName<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", span_method(self.method))?;
        if let Some(path) = self.path {
            write!(f, " {}", path.as_str())?;
        }
        Ok(())
    }
}

fn report_server_fault(response: &Response<Body>, span: &tracing::Span) {
    let status = response.status();
    if !status.is_server_error() {
        return;
    }
    match response.extensions().get::<ErrorReport>() {
        _ if status == StatusCode::SERVICE_UNAVAILABLE => {},
        Some(ErrorReport::Handled) => {},
        Some(ErrorReport::Fault {
            error,
            exception_type,
        }) => crate::exception!(
            name: "http.server.request.exception",
            error_type: status.as_str(),
            exception_type: exception_type,
            error: **error,
            "Request failed"
        ),
        None => {
            let error: Box<dyn Error + Send + Sync> =
                format!("Server error response {status}").into();
            crate::exception!(
                name: "http.server.request.exception",
                error_type: status.as_str(),
                exception_type: std::any::type_name::<StatusCode>(),
                error: *error,
                "Request failed"
            )
        },
    }
    crate::record_error(span, status.as_str(), "");
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn first_entry<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    Some(header(headers, name)?.split(',').next()?.trim()).filter(|value| !value.is_empty())
}

fn forwarded<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    first_entry(headers, "forwarded")?
        .split(';')
        .find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            key.trim()
                .eq_ignore_ascii_case(name)
                .then(|| value.trim().trim_matches('"'))
        })
}

fn url_scheme(request: &Request) -> &str {
    let headers = request.headers();
    forwarded(headers, "proto")
        .or_else(|| first_entry(headers, "x-forwarded-proto"))
        .or_else(|| request.uri().scheme_str())
        .unwrap_or("http")
}

fn host_address(host: &str) -> &str {
    match host.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or(rest),
        None if host.matches(':').count() == 1 => host.split(':').next().unwrap_or(host),
        None => host,
    }
}

fn client_address(request: &Request) -> Option<&str> {
    let headers = request.headers();
    forwarded(headers, "for")
        .or_else(|| first_entry(headers, "x-forwarded-for"))
        .map(host_address)
}

fn server_authority(request: &Request) -> Option<(String, Option<u16>)> {
    let headers = request.headers();
    let authority: Authority = forwarded(headers, "host")
        .or_else(|| first_entry(headers, "x-forwarded-host"))
        .or_else(|| request.uri().authority().map(Authority::as_str))
        .or_else(|| header(headers, HOST.as_str()))?
        .parse()
        .ok()?;
    let port = authority
        .port_u16()
        .or_else(|| header(headers, "x-forwarded-port")?.parse().ok());
    Some((authority.host().trim_matches(['[', ']']).to_owned(), port))
}

fn make_span(request: &Request) -> tracing::Span {
    let path = request.extensions().get::<MatchedPath>();
    let (method, method_original) = request_method(request.method());
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(peer)| *peer);
    let server = server_authority(request);
    let span = tracing::info_span!(
        "http_request",
        "otel.kind" = "server",
        "otel.name" = %HttpSpanName { method, path },
        request_id = header(request.headers(), "x-request-id"),
        { URL_SCHEME } = url_scheme(request),
        { URL_PATH } = request.uri().path(),
        { URL_QUERY } = request.uri().query().map(redact_query).as_deref(),
        { HTTP_REQUEST_METHOD } = method,
        { HTTP_REQUEST_METHOD_ORIGINAL } = method_original,
        { HTTP_ROUTE } = path.map(MatchedPath::as_str),
        { SERVER_ADDRESS } = server.as_ref().map(|(host, _)| host.as_str()),
        { SERVER_PORT } = server.as_ref().and_then(|(_, port)| *port),
        { CLIENT_ADDRESS } = client_address(request)
            .map(str::to_owned)
            .or_else(|| peer.map(|peer| peer.ip().to_string())),
        { NETWORK_PEER_ADDRESS } = peer.map(|peer| display(peer.ip())),
        { NETWORK_PEER_PORT } = peer.map(|peer| peer.port()),
        { USER_AGENT_ORIGINAL } = header(request.headers(), USER_AGENT.as_str()),
        { HTTP_RESPONSE_STATUS_CODE } = Empty,
        "polars_cloud.client_version" = Empty,
    );
    let parent_cx = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });
    if parent_cx.span().span_context().is_valid()
        && let Err(e) = span.set_parent(parent_cx)
    {
        tracing::warn!("unable to set span parent: {e}")
    }
    span
}

pub fn tracing_layer<S>() -> impl Layer<
    S,
    Service: Service<Request, Error = Infallible, Response: IntoResponse, Future: Send>
                 + Clone
                 + Send
                 + Sync,
> + Clone
where
    S: Clone
        + Send
        + Sync
        + Service<Request, Error = Infallible, Response = Response, Future: Send>,
{
    let x_request_id = HeaderName::from_static("x-request-id");

    Stack::new(
        TraceLayer::new_for_http()
            .make_span_with(make_span)
            .on_response(
                |response: &Response<Body>, _latency: Duration, span: &tracing::Span| {
                    // casting to i64 as otel processes unsigned integers as strings
                    span.record(HTTP_RESPONSE_STATUS_CODE, response.status().as_u16() as i64);
                    report_server_fault(response, span);
                },
            )
            .on_failure(()),
        SetRequestIdLayer::new(x_request_id, MakeRequestUuid),
    )
}
