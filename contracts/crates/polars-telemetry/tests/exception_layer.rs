#![cfg(feature = "subscriber")]

use std::error::Error;

use opentelemetry::logs::AnyValue;
use opentelemetry::trace::{Status, TracerProvider as _};
use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use polars_telemetry::subscriber::{ExceptionSignal, StackBuilder};
use polars_telemetry::{
    ERROR_TYPE, EXCEPTION_MESSAGE, EXCEPTION_STACKTRACE, EXCEPTION_TYPE, exception, record_error,
};
use tracing::Subscriber;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Exception {
    span: String,
    error_type: Option<String>,
    exception_type: Option<String>,
    message: Option<String>,
    stacktrace: bool,
}

struct InMemoryTelemetry {
    exporter: InMemorySpanExporter,
    provider: SdkTracerProvider,
    log_exporter: InMemoryLogExporter,
    logger: SdkLoggerProvider,
}

impl Default for InMemoryTelemetry {
    fn default() -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let log_exporter = InMemoryLogExporter::default();
        let logger = SdkLoggerProvider::builder()
            .with_simple_exporter(log_exporter.clone())
            .build();
        Self {
            exporter,
            provider,
            log_exporter,
            logger,
        }
    }
}

impl InMemoryTelemetry {
    fn subscriber(&self, signal: ExceptionSignal) -> impl Subscriber + Send + Sync {
        let stack = StackBuilder::default()
            .tracer(Some(self.provider.tracer("polars-telemetry-test")))
            .logs(Some(&self.logger))
            .signal(signal)
            .build();
        tracing_subscriber::registry().with(stack.with_filter(LevelFilter::INFO))
    }

    fn spans(&self) -> Vec<SpanData> {
        self.provider.force_flush().unwrap();
        self.exporter.get_finished_spans().unwrap()
    }

    fn span(&self, name: &str) -> SpanData {
        self.spans()
            .into_iter()
            .find(|s| s.name == name)
            .unwrap_or_else(|| panic!("span {name} not exported"))
    }

    fn exceptions(&self) -> Vec<Exception> {
        self.spans()
            .iter()
            .flat_map(|span| {
                span.events
                    .iter()
                    .filter(|e| e.name == "exception")
                    .map(move |event| Exception {
                        span: span.name.to_string(),
                        error_type: attribute(&span.attributes, ERROR_TYPE),
                        exception_type: attribute(&event.attributes, EXCEPTION_TYPE),
                        message: attribute(&event.attributes, EXCEPTION_MESSAGE),
                        stacktrace: attribute(&event.attributes, EXCEPTION_STACKTRACE).is_some(),
                    })
            })
            .collect()
    }

    fn records(&self) -> Vec<String> {
        self.logger.force_flush().unwrap();
        let text = |v: &AnyValue| match v {
            AnyValue::String(s) => s.to_string(),
            AnyValue::Int(i) => i.to_string(),
            other => format!("{other:?}"),
        };
        let logs = self.log_exporter.get_emitted_logs().unwrap();
        logs.into_iter()
            .map(|log| {
                let mut attributes: Vec<_> = log
                    .record
                    .attributes_iter()
                    .filter(|(k, _)| !k.as_str().starts_with("code."))
                    .map(|(k, v)| match k.as_str() {
                        "exception.stacktrace" => format!("{k}=*"),
                        _ => format!("{k}={}", text(v)),
                    })
                    .collect();
                attributes.sort();
                let name = log.record.event_name().unwrap_or("-");
                let body = log.record.body().map(text).unwrap_or_default();
                format!("{name}|{body}|{}", attributes.join(","))
            })
            .collect()
    }
}

fn attribute_values(span: &SpanData, key: &str) -> Vec<String> {
    span.attributes
        .iter()
        .filter(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
        .collect()
}

fn attribute(attributes: &[opentelemetry::KeyValue], key: &str) -> Option<String> {
    attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}

#[derive(Debug, thiserror::Error)]
#[error("outer")]
struct Outer(#[source] std::io::Error);

fn io(message: &str) -> std::io::Error {
    std::io::Error::other(message.to_owned())
}

fn exception(error_type: Option<&str>, exception_type: &str, message: &str) -> Exception {
    Exception {
        span: "s".to_owned(),
        error_type: error_type.map(str::to_owned),
        exception_type: Some(exception_type.to_owned()),
        message: Some(message.to_owned()),
        stacktrace: true,
    }
}

type Case = (
    &'static str,
    fn(),
    Status,
    Vec<&'static str>,
    Vec<Exception>,
);

#[test]
fn errors_mark_their_span_and_write_error_type_once_at_close() {
    let io_type = std::any::type_name::<std::io::Error>();
    let cases: Vec<Case> = vec![
        (
            "exception in a nested span marks only that span",
            || {
                let _outer = tracing::info_span!("outer").entered();
                tracing::info_span!("s").in_scope(|| {
                    exception!(error_type: "E", error: Outer(io("cause")), "failed");
                });
            },
            Status::error("outer: cause"),
            vec!["E"],
            vec![exception(
                Some("E"),
                std::any::type_name::<Outer>(),
                "outer: cause",
            )],
        ),
        (
            "plain error writes _OTHER",
            || tracing::info_span!("s").in_scope(|| tracing::error!("boom")),
            Status::error(""),
            vec!["_OTHER"],
            vec![],
        ),
        (
            "an exception label beats _OTHER",
            || {
                tracing::info_span!("s").in_scope(|| {
                    tracing::error!("boom");
                    exception!(error_type: "E", error: io("x"), "failed");
                })
            },
            Status::error("x"),
            vec!["E"],
            vec![exception(Some("E"), io_type, "x")],
        ),
        (
            "a transport error type beats an exception label, the first message wins",
            || {
                let span = tracing::info_span!("s");
                span.in_scope(|| exception!(error_type: "E", error: io("x"), "failed"));
                record_error(&span, "INTERNAL", "transport");
            },
            Status::error("x"),
            vec!["INTERNAL"],
            vec![exception(Some("INTERNAL"), io_type, "x")],
        ),
        (
            "the first of two exceptions sets error.type and the status message",
            || {
                tracing::info_span!("s").in_scope(|| {
                    exception!(error_type: "First", error: io("one"), "failed");
                    exception!(error_type: "Second", error: io("two"), "failed");
                })
            },
            Status::error("one"),
            vec!["First"],
            vec![
                exception(Some("First"), io_type, "one"),
                exception(Some("First"), io_type, "two"),
            ],
        ),
        (
            "a warning exception leaves the span unset",
            || {
                tracing::info_span!("s").in_scope(|| {
                    exception!(level: WARN, error_type: "W", error: io("w"), "retrying");
                })
            },
            Status::Unset,
            vec![],
            vec![exception(None, io_type, "w")],
        ),
        (
            "exception under a filtered span lands on the nearest exported ancestor",
            || {
                let _s = tracing::info_span!("s").entered();
                tracing::debug_span!("filtered").in_scope(|| {
                    exception!(error_type: "E", error: io("x"), "failed");
                });
            },
            Status::error("x"),
            vec!["E"],
            vec![exception(Some("E"), io_type, "x")],
        ),
    ];
    for (name, emit, status, error_types, exceptions) in cases {
        let spans = InMemoryTelemetry::default();
        tracing::subscriber::with_default(spans.subscriber(ExceptionSignal::SpanEvents), emit);
        let span = spans.span("s");
        assert_eq!(span.status, status, "{name}");
        assert_eq!(attribute_values(&span, ERROR_TYPE), error_types, "{name}");
        assert!(
            spans
                .spans()
                .iter()
                .filter(|s| s.name != "s")
                .all(|s| s.status == Status::Unset),
            "{name}"
        );
        assert_eq!(spans.exceptions(), exceptions, "{name}");
    }
}

type RecordCase = (&'static str, ExceptionSignal, fn(), usize, String);

#[test]
fn records_follow_the_exception_signal() {
    let in_span: fn() = || {
        let _outer = tracing::info_span!("outer", k = "outer").entered();
        tracing::info_span!("s", k = "inner").in_scope(|| {
            exception!(error_type: "E", error: Outer(io("cause")), "failed");
        });
    };
    let outer_type = std::any::type_name::<Outer>();
    let cases: [RecordCase; 5] = [
        (
            "an exception under logs is one record and no span event",
            ExceptionSignal::Logs,
            in_span,
            0,
            format!(
                "exception|failed|error.type=E,exception.message=outer: cause,exception.stacktrace=*,exception.type={outer_type},k=inner"
            ),
        ),
        (
            "an exception under span events is a span event and a plain record",
            ExceptionSignal::SpanEvents,
            in_span,
            1,
            format!("-|failed|exception.message=outer: cause,exception.type={outer_type},k=inner"),
        ),
        (
            "a plain error is a record with its chain and no event name",
            ExceptionSignal::Logs,
            || {
                tracing::info_span!("s", k = "inner").in_scope(|| {
                    tracing::error!(error = &Outer(io("cause")) as &dyn Error, "boom");
                })
            },
            0,
            "-|boom|exception.message=outer: cause,k=inner".to_owned(),
        ),
        (
            "an event with an explicit parent carries that span's fields",
            ExceptionSignal::Logs,
            || {
                let s = tracing::info_span!("s", k = "inner");
                let _other = tracing::info_span!("other", k = "other").entered();
                tracing::info!(parent: &s, n = 1, "hello");
            },
            0,
            "-|hello|k=inner,n=1".to_owned(),
        ),
        (
            "an error only known as dyn Error has no exception.type",
            ExceptionSignal::Logs,
            || {
                exception!(
                    error_type: "E",
                    error: *Box::<dyn Error + Send + Sync>::from("x"),
                    "failed"
                )
            },
            0,
            "exception|failed|error.type=E,exception.message=x,exception.stacktrace=*".to_owned(),
        ),
    ];
    for (name, signal, emit, span_events, expected) in cases {
        let spans = InMemoryTelemetry::default();
        tracing::subscriber::with_default(spans.subscriber(signal), emit);
        assert_eq!(spans.records(), [expected], "{name}");
        assert_eq!(spans.exceptions().len(), span_events, "{name}");
    }
}

#[cfg(all(feature = "grpc", feature = "http-client"))]
mod client {
    use futures_util::FutureExt as _;
    use polars_telemetry::grpc::OtelLayer;

    use super::*;

    fn grpc_call(respond: fn() -> std::io::Result<http::Response<tonic::body::Body>>) {
        let target = "https://api.example:8443".parse().unwrap();
        grpc(OtelLayer::client(&target), respond);
    }

    fn grpc(layer: OtelLayer, respond: fn() -> std::io::Result<http::Response<tonic::body::Body>>) {
        use http_body_util::BodyExt as _;
        use tower::{Layer as _, Service as _};

        let mut service = layer.layer(tower::service_fn(move |_| std::future::ready(respond())));
        let request = http::Request::post("/pkg.Svc/Method")
            .body(tonic::body::Body::empty())
            .unwrap();
        runtime().block_on(async {
            if let Ok(response) = service.call(request).await {
                let _ = response.into_body().collect().await;
            }
        });
    }

    fn grpc_response(
        headers: &[(&'static str, &'static str)],
        trailers: &[(&'static str, &'static str)],
    ) -> http::Response<tonic::body::Body> {
        use http_body::Frame;
        use tonic::codegen::Bytes;

        let map = |pairs: &[(&'static str, &'static str)]| {
            pairs
                .iter()
                .map(|(k, v)| {
                    (
                        http::HeaderName::from_static(k),
                        http::HeaderValue::from_static(v),
                    )
                })
                .collect::<http::HeaderMap>()
        };
        let frames = [
            Ok::<_, tonic::Status>(Frame::data(Bytes::from_static(b"m"))),
            Ok(Frame::trailers(map(trailers))),
        ];
        let mut response = http::Response::new(tonic::body::Body::new(
            http_body_util::StreamBody::new(futures_util::stream::iter(frames)),
        ));
        *response.headers_mut() = map(headers);
        response
    }

    #[derive(Debug, thiserror::Error)]
    #[error("unreachable")]
    struct Unreachable(#[source] reqwest_middleware::reqwest::Error);

    struct Respond(fn() -> reqwest_middleware::Result<reqwest_middleware::reqwest::Response>);

    #[async_trait::async_trait]
    impl reqwest_middleware::Middleware for Respond {
        async fn handle(
            &self,
            _: reqwest_middleware::reqwest::Request,
            _: &mut http::Extensions,
            _: reqwest_middleware::Next<'_>,
        ) -> reqwest_middleware::Result<reqwest_middleware::reqwest::Response> {
            (self.0)()
        }
    }

    fn http_call(
        respond: fn() -> reqwest_middleware::Result<reqwest_middleware::reqwest::Response>,
    ) {
        let client =
            reqwest_middleware::ClientBuilder::new(reqwest_middleware::reqwest::Client::new())
                .with(polars_telemetry::http_client::TracingMiddleware::new())
                .with(Respond(respond))
                .build();
        let url = "https://api.example/v1/items?token=secret&id=7";
        runtime().block_on(async {
            let _ = client.get(url).send().await;
        });
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    }

    #[test]
    fn client_calls_record_semconv_attributes_and_warn_exceptions() {
        let grpc = [
            ("rpc.system.name", "grpc"),
            ("rpc.method", "pkg.Svc/Method"),
            ("server.address", "api.example"),
            ("server.port", "8443"),
        ];
        let http = [
            ("http.request.method", "GET"),
            (
                "url.full",
                "https://api.example/v1/items?token=REDACTED&id=7",
            ),
            ("server.address", "api.example"),
            ("server.port", "443"),
        ];
        let client_exception =
            |span: &str, error_type: &str, exception_type: &str, message: &str| Exception {
                span: span.to_owned(),
                error_type: Some(error_type.to_owned()),
                exception_type: Some(exception_type.to_owned()),
                message: Some(message.to_owned()),
                stacktrace: false,
            };
        let status_type = std::any::type_name::<tonic::Status>();
        let io_type = std::any::type_name::<std::io::Error>();
        type ClientCase = (
            &'static str,
            fn(),
            &'static str,
            Vec<(&'static str, &'static str)>,
            Vec<&'static str>,
            Status,
            Vec<Exception>,
        );
        let cases: Vec<ClientCase> = vec![
            (
                "a gRPC OK in the trailers",
                || grpc_call(|| Ok(grpc_response(&[], &[("grpc-status", "0")]))),
                "pkg.Svc/Method",
                [&grpc[..], &[("rpc.status_code", "OK")]].concat(),
                vec![],
                Status::Unset,
                vec![],
            ),
            (
                "a gRPC trailers-only NOT_FOUND",
                || {
                    grpc_call(|| {
                        Ok(grpc_response(
                            &[("grpc-status", "5"), ("grpc-message", "no such query")],
                            &[],
                        ))
                    })
                },
                "pkg.Svc/Method",
                [&grpc[..], &[("rpc.status_code", "NOT_FOUND")]].concat(),
                vec!["NOT_FOUND"],
                Status::error("no such query"),
                vec![client_exception(
                    "pkg.Svc/Method",
                    "NOT_FOUND",
                    status_type,
                    "no such query",
                )],
            ),
            (
                "a gRPC transport error",
                || grpc_call(|| Err(io("connection refused"))),
                "pkg.Svc/Method",
                grpc.to_vec(),
                vec![io_type],
                Status::error("connection refused"),
                vec![client_exception(
                    "pkg.Svc/Method",
                    io_type,
                    io_type,
                    "connection refused",
                )],
            ),
            (
                "an HTTP 200",
                || http_call(|| Ok(http::Response::new("ok").into())),
                "GET",
                [
                    &http[..],
                    &[
                        ("http.response.status_code", "200"),
                        ("network.protocol.version", "1.1"),
                    ],
                ]
                .concat(),
                vec![],
                Status::Unset,
                vec![],
            ),
            (
                "an HTTP 503 is an error without an exception",
                || {
                    http_call(|| {
                        let mut response = http::Response::new("busy");
                        *response.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
                        Ok(response.into())
                    })
                },
                "GET",
                [&http[..], &[("http.response.status_code", "503")]].concat(),
                vec!["503"],
                Status::error(""),
                vec![],
            ),
            (
                "a wrapped reqwest error keeps only a redacted URL",
                || {
                    http_call(|| {
                        let presigned = "ftp://bucket/key?X-Amz-Signature=secret";
                        let error = reqwest_middleware::reqwest::Client::new()
                            .get(presigned)
                            .send()
                            .now_or_never()
                            .unwrap()
                            .unwrap_err();
                        Err(reqwest_middleware::Error::middleware(Unreachable(error)))
                    })
                },
                "GET",
                http.to_vec(),
                vec!["anyhow::Error"],
                Status::error(
                    "unreachable: builder error for url (ftp://bucket/key?X-Amz-Signature=REDACTED): URL scheme is not allowed",
                ),
                vec![client_exception(
                    "GET",
                    "anyhow::Error",
                    "anyhow::Error",
                    "unreachable: builder error for url (ftp://bucket/key?X-Amz-Signature=REDACTED): URL scheme is not allowed",
                )],
            ),
        ];
        for (name, call, span_name, attributes, error_types, status, exceptions) in cases {
            let spans = InMemoryTelemetry::default();
            let warn_or_below = tracing_subscriber::filter::filter_fn(|meta| {
                *meta.level() != tracing::Level::ERROR
            });
            tracing::subscriber::with_default(
                spans
                    .subscriber(ExceptionSignal::SpanEvents)
                    .with(warn_or_below),
                call,
            );
            let span = spans.span(span_name);
            assert_eq!(
                span.span_kind,
                opentelemetry::trace::SpanKind::Client,
                "{name}"
            );
            for (key, value) in attributes {
                assert_eq!(attribute_values(&span, key), [value], "{name}: {key}");
            }
            assert_eq!(attribute_values(&span, ERROR_TYPE), error_types, "{name}");
            assert_eq!(span.status, status, "{name}");
            assert_eq!(spans.exceptions(), exceptions, "{name}");
        }
    }

    #[test]
    fn server_calls_record_the_status_from_the_trailers() {
        let status_type = std::any::type_name::<tonic::Status>();
        type ServerCase = (&'static str, fn(), &'static str, Status, Vec<Exception>);
        let cases: [ServerCase; 2] = [
            (
                "an OK in the trailers",
                || {
                    grpc(OtelLayer::server(), || {
                        Ok(grpc_response(&[], &[("grpc-status", "0")]))
                    })
                },
                "OK",
                Status::Unset,
                vec![],
            ),
            (
                "an INTERNAL in the trailers is a server fault",
                || {
                    grpc(OtelLayer::server(), || {
                        Ok(grpc_response(
                            &[],
                            &[("grpc-status", "13"), ("grpc-message", "boom")],
                        ))
                    })
                },
                "INTERNAL",
                Status::error("boom"),
                vec![Exception {
                    span: "pkg.Svc/Method".to_owned(),
                    error_type: Some("INTERNAL".to_owned()),
                    exception_type: Some(status_type.to_owned()),
                    message: Some("boom".to_owned()),
                    stacktrace: true,
                }],
            ),
        ];
        for (name, call, code, status, exceptions) in cases {
            let spans = InMemoryTelemetry::default();
            tracing::subscriber::with_default(spans.subscriber(ExceptionSignal::SpanEvents), call);
            let span = spans.span("pkg.Svc/Method");
            assert_eq!(
                span.span_kind,
                opentelemetry::trace::SpanKind::Server,
                "{name}"
            );
            assert_eq!(attribute_values(&span, "rpc.status_code"), [code], "{name}");
            assert_eq!(span.status, status, "{name}");
            assert_eq!(spans.exceptions(), exceptions, "{name}");
        }
    }
}

#[cfg(feature = "http-server")]
mod server {
    use std::net::SocketAddr;

    use axum::extract::ConnectInfo;
    use tower::ServiceExt as _;

    use super::*;

    const KEYS: [&str; 10] = [
        "http.request.method",
        "http.request.method_original",
        "http.route",
        "url.scheme",
        "url.query",
        "server.address",
        "server.port",
        "client.address",
        "network.peer.address",
        "network.peer.port",
    ];

    fn serve(method: &str, uri: &str, headers: &[(&str, &str)], peer: Option<SocketAddr>) {
        let mut request = http::Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let mut request = request.body(axum::body::Body::empty()).unwrap();
        if let Some(peer) = peer {
            request.extensions_mut().insert(ConnectInfo(peer));
        }
        let router = axum::Router::new()
            .route("/items/{id}", axum::routing::any(|| async { "ok" }))
            .layer(polars_telemetry::http_server::tracing_layer());
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(router.oneshot(request))
            .unwrap();
    }

    #[test]
    fn server_spans_record_the_original_request() {
        type ServerCase = (
            &'static str,
            fn(),
            &'static str,
            Vec<(&'static str, &'static str)>,
        );
        let cases: [ServerCase; 3] = [
            (
                "a direct request",
                || {
                    serve(
                        "GET",
                        "/items/7?token=secret",
                        &[("host", "api.example:8443")],
                        None,
                    )
                },
                "GET /items/{id}",
                vec![
                    ("http.request.method", "GET"),
                    ("http.route", "/items/{id}"),
                    ("url.scheme", "http"),
                    ("url.query", "token=REDACTED"),
                    ("server.address", "api.example"),
                    ("server.port", "8443"),
                ],
            ),
            (
                "an unknown method behind the load balancer",
                || {
                    serve(
                        "FOO",
                        "/items/7",
                        &[
                            ("host", "api.example"),
                            ("x-forwarded-proto", "https"),
                            ("x-forwarded-port", "443"),
                            ("x-forwarded-for", "203.0.113.7, 10.0.0.2"),
                        ],
                        Some(SocketAddr::from(([10, 0, 0, 2], 4711))),
                    )
                },
                "HTTP /items/{id}",
                vec![
                    ("http.request.method", "_OTHER"),
                    ("http.request.method_original", "FOO"),
                    ("http.route", "/items/{id}"),
                    ("url.scheme", "https"),
                    ("server.address", "api.example"),
                    ("server.port", "443"),
                    ("client.address", "203.0.113.7"),
                    ("network.peer.address", "10.0.0.2"),
                    ("network.peer.port", "4711"),
                ],
            ),
            (
                "a Forwarded header wins over X-Forwarded-*",
                || {
                    serve(
                        "GET",
                        "/items/7",
                        &[
                            ("host", "internal"),
                            (
                                "forwarded",
                                r#"for="[2001:db8::1]:4711";proto=https;host=fwd.example:444"#,
                            ),
                            ("x-forwarded-proto", "http"),
                            ("x-forwarded-for", "198.51.100.1"),
                        ],
                        None,
                    )
                },
                "GET /items/{id}",
                vec![
                    ("http.request.method", "GET"),
                    ("http.route", "/items/{id}"),
                    ("url.scheme", "https"),
                    ("server.address", "fwd.example"),
                    ("server.port", "444"),
                    ("client.address", "2001:db8::1"),
                ],
            ),
        ];
        for (name, call, span_name, expected) in cases {
            let spans = InMemoryTelemetry::default();
            tracing::subscriber::with_default(spans.subscriber(ExceptionSignal::Logs), call);
            let span = spans.span(span_name);
            let actual: Vec<_> = KEYS
                .into_iter()
                .filter_map(|key| Some((key, attribute(&span.attributes, key)?)))
                .collect();
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(key, value)| (key, value.to_owned()))
                .collect();
            assert_eq!(actual, expected, "{name}");
        }
    }
}
