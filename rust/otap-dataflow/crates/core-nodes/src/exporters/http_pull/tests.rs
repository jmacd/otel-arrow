// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use otel_arrow_dfe_pdata::otap::Metrics;
use otel_arrow_dfe_pdata_codec::testing::{
    DECODE_ONLY_ENCODING, ENCODE_ONLY_ENCODING, TEST_ENCODING,
};
use std::cell::Cell;

struct EmptySource(Cell<usize>);

impl SnapshotSource for EmptySource {
    type Lease = ();

    fn signal(&self) -> SignalType {
        SignalType::Metrics
    }

    fn latest(&self) -> Result<Option<(OtapArrowRecords, ())>, SnapshotHttpError> {
        self.0.set(self.0.get() + 1);
        Ok(Some((Metrics::default().into(), ())))
    }
}

fn bind(offers: &[(&str, PdataEncoding)]) -> Result<SnapshotRoute<EmptySource>, SnapshotHttpError> {
    SnapshotRoute::bind(
        "/snapshot",
        EmptySource(Cell::new(0)),
        CodecService::new()?,
        offers,
        NonZeroUsize::new(1024).unwrap(),
    )
}

fn get(accept: &[&str]) -> Request<()> {
    let mut request = Request::get("/snapshot");
    for &field in accept {
        request = request.header(header::ACCEPT, field);
    }
    request.body(()).unwrap()
}

/// Scenario: Ordered metrics offers receive parameterized exclusions, multiple Accept fields, wildcards and equal-weight preferences.
/// Guarantees: The most specific match sets each offer's weight, a quoted comma stays in one value, and ties use server order.
#[test]
fn selects_the_acceptable_representation_before_reading() {
    let default = "application/x-test; profile=\"edge,one\"";
    let protobuf = "application/x-protobuf";
    let route = bind(&[(default, TEST_ENCODING), (protobuf, PdataEncoding::OTLP)]).unwrap();
    for (fields, expected) in [
        (vec![], default),
        (vec!["application/*;q=0.4, */*;q=1"], default),
        (
            vec!["application/x-protobuf;q=0.8", "application/*;q=0.2"],
            protobuf,
        ),
        (
            vec!["application/x-test;profile=\"edge,one\";q=0, application/x-test;q=1, */*;q=0.1"],
            protobuf,
        ),
        (
            vec![r#"APPLICATION/X-TEST ; profile="edge\,one" ; q=0, application/*"#],
            protobuf,
        ),
        (
            vec!["application/x-protobuf;q=0.5, application/x-test;q=0.500"],
            default,
        ),
    ] {
        let response = route.respond(&get(&fields)).unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], expected);
        assert_eq!(response.headers()[header::VARY], "Accept");
    }
    assert_eq!(route.source.0.get(), 6);
    for (request, status) in [
        (
            get(&["application/*;q=0, */*;q=1"]),
            StatusCode::NOT_ACCEPTABLE,
        ),
        (get(&["text/plain"]), StatusCode::NOT_ACCEPTABLE),
        (
            get(&["application/x-protobuf;q=1.001"]),
            StatusCode::BAD_REQUEST,
        ),
        (
            get(&[r#"application/x-test;profile="unterminated"#]),
            StatusCode::BAD_REQUEST,
        ),
        (
            get(&[&vec!["*/*"; 33].join(",")]),
            StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
        ),
        (
            Request::post("/snapshot").body(()).unwrap(),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Request::get("/other").body(()).unwrap(),
            StatusCode::NOT_FOUND,
        ),
        (
            Request::get("/snapshot?at=1").body(()).unwrap(),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let response = route.respond(&request).unwrap();
        assert_eq!(response.status(), status);
        if status == StatusCode::METHOD_NOT_ALLOWED {
            assert_eq!(response.headers()[header::ALLOW], "GET");
        }
    }
    assert_eq!(
        route.source.0.get(),
        6,
        "invalid requests never acquire a snapshot"
    );
}

/// Scenario: A route declares equivalent media types in different parameter order, a decode-only codec, or a logs-only encoder for metrics.
/// Guarantees: Bad bindings fail during setup, before serving a request or contacting the source.
#[test]
fn rejects_ambiguous_offers_and_incompatible_codecs() {
    assert!(matches!(
        bind(&[
            ("text/plain; version=1; charset=UTF-8", TEST_ENCODING),
            (
                "TEXT/PLAIN; charset=utf-8; version=\"1\"",
                PdataEncoding::OTLP
            ),
        ]),
        Err(SnapshotHttpError::InvalidRoute(_))
    ));
    for encoding in [
        DECODE_ONLY_ENCODING,
        ENCODE_ONLY_ENCODING,
        PdataEncoding::new("not-registered"),
    ] {
        assert!(matches!(
            bind(&[("application/octet-stream", encoding)]),
            Err(SnapshotHttpError::Codec(_))
        ));
    }
}

/// Scenario: A logs route uses a pipeline-selected encoder that returns owned bytes without enforcing the supplied size policy.
/// Guarantees: The bound implementation supplies the body, an exact-size response succeeds, and an over-limit result never reaches the client.
#[test]
fn selected_codec_is_used_and_final_size_is_enforced() {
    use otel_arrow_dfe_config::codecs::CodecsConfig;
    use otel_arrow_dfe_pdata_codec::{
        CodecMetadata, CodecRegistration, CodecRegistry, CodecServiceBuilder, PdataEncoder,
    };
    use std::sync::Arc;

    struct Logs;
    impl SnapshotSource for Logs {
        type Lease = ();
        fn signal(&self) -> SignalType {
            SignalType::Logs
        }
        fn latest(&self) -> Result<Option<(OtapArrowRecords, ())>, SnapshotHttpError> {
            Ok(Some((OtapArrowRecords::Logs(Default::default()), ())))
        }
    }

    struct Encoder(&'static [u8]);
    impl PdataEncoder for Encoder {
        fn encode(&mut self, _: OtapArrowRecords) -> Result<Bytes, CodecError> {
            Ok(Bytes::from_static(self.0))
        }
    }
    const ENCODING: PdataEncoding = PdataEncoding::new("pull-test");
    static META: CodecMetadata = CodecMetadata::new(ENCODING, &[SignalType::Logs]);
    static CODECS: [CodecRegistration; 2] = [
        CodecRegistration::new(&META)
            .with_implementation("test.default")
            .with_default_for_encoding()
            .with_encoder(|_| Ok(Box::new(Encoder(b"default")))),
        CodecRegistration::new(&META)
            .with_implementation("test.bound")
            .with_encoder(|_| Ok(Box::new(Encoder(b"bound")))),
    ];
    let config: CodecsConfig =
        serde_yaml::from_str("bindings: {pull-test: {implementation: test.bound}}").unwrap();
    let codecs =
        CodecServiceBuilder::from_registry(Arc::new(CodecRegistry::validate(&CODECS).unwrap()))
            .with_configuration(CodecsConfig::resolve([&config]))
            .build()
            .unwrap();
    let route = |limit: usize| {
        let declaration: SnapshotRouteConfig<String> = serde_json::from_value(serde_json::json!({
            "path": "/snapshot", "source": "logs", "max_response_bytes": limit,
            "offers": [{"media_type": "application/x-pull-test", "encoding": ENCODING.as_str()}]
        }))
        .unwrap();
        declaration
            .bind(&codecs, |name| match name.as_str() {
                "logs" => Ok(Logs),
                _ => Err(SnapshotHttpError::UnknownSource(name)),
            })
            .unwrap()
    };
    assert_eq!(
        route(5).respond(&get(&[])).unwrap().body().as_ref(),
        b"bound"
    );
    let err = route(4).respond(&get(&[])).unwrap_err();
    assert!(matches!(
        err,
        SnapshotHttpError::Codec(CodecError::EncodedSizeLimitExceeded {
            actual: 5,
            limit: 4,
            ..
        })
    ));
    assert!(err.response().body().is_empty());
}
