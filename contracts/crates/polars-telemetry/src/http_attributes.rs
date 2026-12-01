use http::Method;

const KNOWN_METHODS: [Method; 10] = [
    Method::CONNECT,
    Method::DELETE,
    Method::GET,
    Method::HEAD,
    Method::OPTIONS,
    Method::PATCH,
    Method::POST,
    Method::PUT,
    Method::QUERY,
    Method::TRACE,
];

pub(crate) fn request_method(method: &Method) -> (&str, Option<&str>) {
    if KNOWN_METHODS.contains(method) {
        (method.as_str(), None)
    } else {
        ("_OTHER", Some(method.as_str()))
    }
}

pub(crate) fn span_method(method: &str) -> &str {
    if method == "_OTHER" { "HTTP" } else { method }
}
