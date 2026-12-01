use std::borrow::Cow;

const REDACTED_VALUE: &str = "REDACTED";

/// Query parameter names whose values must not reach a tracing backend. The
/// [OpenTelemetry HTTP semantic conventions](https://opentelemetry.io/docs/specs/semconv/registry/attributes/url/#url-query)
/// require instrumentation to redact such values from `url.query` in case-sensitive way.
const SENSITIVE_QUERY_PARAMS: &[&str] = &[
    // Defaults named by the semantic conventions.
    "AWSAccessKeyId",
    "Signature",
    "X-Amz-Credential",
    "X-Amz-Security-Token",
    "X-Amz-Signature",
    "X-Goog-Signature",
    "sig",
    // Used by our own endpoints.
    "email",
    "key",
    "ticket",
    "token",
];

fn sensitive_param_name(pair: &str) -> Option<&str> {
    let (name, _) = pair.split_once('=')?;
    SENSITIVE_QUERY_PARAMS.contains(&name).then_some(name)
}

pub(crate) fn redact_query(query: &str) -> Cow<'_, str> {
    if query
        .split('&')
        .all(|pair| sensitive_param_name(pair).is_none())
    {
        return Cow::Borrowed(query);
    }

    let mut redacted = String::with_capacity(query.len());
    for (index, pair) in query.split('&').enumerate() {
        if index > 0 {
            redacted.push('&');
        }
        match sensitive_param_name(pair) {
            Some(name) => {
                redacted.push_str(name);
                redacted.push('=');
                redacted.push_str(REDACTED_VALUE);
            },
            None => redacted.push_str(pair),
        }
    }
    Cow::Owned(redacted)
}

#[cfg(feature = "http-client")]
pub(crate) fn redact_url(url: &url::Url) -> url::Url {
    let mut url = url.clone();
    if !url.username().is_empty() || url.password().is_some() {
        let _ = url.set_username(REDACTED_VALUE);
        let _ = url.set_password(Some(REDACTED_VALUE));
    }
    if let Some(Cow::Owned(query)) = url.query().map(redact_query) {
        url.set_query(Some(&query));
    }
    url
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_query_is_unchanged() {
        assert_eq!(redact_query(""), "");
        assert!(matches!(redact_query(""), Cow::Borrowed(_)));
    }

    #[test]
    fn query_without_sensitive_params_is_not_copied() {
        let query = "id=0198c1a2&limit=25";
        assert_eq!(redact_query(query), query);
        assert!(matches!(redact_query(query), Cow::Borrowed(_)));
    }

    #[test]
    fn single_sensitive_param_is_redacted() {
        assert_eq!(redact_query("key=cf3a9b1d"), "key=REDACTED");
    }

    #[test]
    fn only_sensitive_params_are_redacted() {
        assert_eq!(
            redact_query("id=0198c1a2&key=cf3a9b1d&redirect=/organizations"),
            "id=0198c1a2&key=REDACTED&redirect=/organizations"
        );
        assert_eq!(
            redact_query("token=a&monkey=b&email=c&keyword=d"),
            "token=REDACTED&monkey=b&email=REDACTED&keyword=d"
        );
    }

    #[test]
    fn valueless_params_are_kept() {
        assert_eq!(redact_query("flag"), "flag");
        assert_eq!(redact_query("flag&key=cf3a9b1d"), "flag&key=REDACTED");
        assert_eq!(redact_query("key"), "key");
    }

    #[test]
    fn every_occurrence_of_a_repeated_param_is_redacted() {
        assert_eq!(
            redact_query("token=first&token=second"),
            "token=REDACTED&token=REDACTED"
        );
        assert_eq!(redact_query("page=1&page=2"), "page=1&page=2");
    }

    #[test]
    fn param_names_match_case_sensitively() {
        assert_eq!(redact_query("Key=cf3a9b1d"), "Key=cf3a9b1d");
        assert_eq!(redact_query("TOKEN=cf3a9b1d"), "TOKEN=cf3a9b1d");
        assert_eq!(redact_query("Email=a%40b.com"), "Email=a%40b.com");
        assert_eq!(
            redact_query("x-amz-signature=cf3a9b1d"),
            "x-amz-signature=cf3a9b1d"
        );
    }

    #[test]
    fn params_our_endpoints_actually_use_are_redacted() {
        assert_eq!(
            redact_query("id=0198c1a2&key=cf3a9b1d"),
            "id=0198c1a2&key=REDACTED"
        );
        assert_eq!(
            redact_query("token=cf3a9b1d&flavor=default"),
            "token=REDACTED&flavor=default"
        );
        assert_eq!(
            redact_query("email=someone%40example.com&limit=25"),
            "email=REDACTED&limit=25"
        );
    }

    #[test]
    fn semantic_convention_defaults_are_redacted() {
        assert_eq!(redact_query("sig=cf3a9b1d"), "sig=REDACTED");
        assert_eq!(
            redact_query("X-Amz-Signature=a&X-Amz-Credential=b&X-Amz-Security-Token=c"),
            "X-Amz-Signature=REDACTED&X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED"
        );
        assert_eq!(
            redact_query("X-Goog-Signature=cf3a9b1d"),
            "X-Goog-Signature=REDACTED"
        );
        assert_eq!(
            redact_query("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=a"),
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=REDACTED"
        );
        assert_eq!(
            redact_query("AWSAccessKeyId=a&Signature=b&Expires=1"),
            "AWSAccessKeyId=REDACTED&Signature=REDACTED&Expires=1"
        );
    }

    #[cfg(feature = "http-client")]
    #[test]
    fn urls_lose_credentials_and_sensitive_query_values() {
        let url = url::Url::parse("https://u:p@h/x?key=1#f").unwrap();
        assert_eq!(
            redact_url(&url).as_str(),
            "https://REDACTED:REDACTED@h/x?key=REDACTED#f"
        );
    }

    #[test]
    fn empty_and_multi_segment_values_are_handled() {
        assert_eq!(redact_query("key="), "key=REDACTED");
        assert_eq!(redact_query("token=a=b"), "token=REDACTED");
    }
}
