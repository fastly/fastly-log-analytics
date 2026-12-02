#[path = "../src/main.rs"]
mod cloud_main;

use cloud_main::{translate_application_response, TranslatedHeader};
use std::collections::BTreeMap;

#[test]
fn translation_preserves_status_and_regular_headers() {
    let headers = BTreeMap::from([
        ("content-range".to_owned(), "bytes 0-9/20".to_owned()),
        ("x-response-id".to_owned(), "request-123".to_owned()),
    ]);

    let translated = translate_application_response(206, headers, Vec::new());

    assert_eq!(
        (translated.status, translated.headers),
        (
            206,
            vec![
                TranslatedHeader::Set {
                    name: "content-range".to_owned(),
                    value: "bytes 0-9/20".to_owned(),
                },
                TranslatedHeader::Set {
                    name: "x-response-id".to_owned(),
                    value: "request-123".to_owned(),
                },
            ]
        )
    );
}

#[test]
fn translation_preserves_multiple_set_cookies_without_collapsing_them() {
    let headers = BTreeMap::from([
        ("cache-control".to_owned(), "private".to_owned()),
        (
            "Set-Cookie".to_owned(),
            "session=stale, setup=stale".to_owned(),
        ),
    ]);
    let set_cookies = vec![
        "session=active; Path=/; HttpOnly".to_owned(),
        "setup=ready; Path=/setup; SameSite=Strict".to_owned(),
    ];

    let translated = translate_application_response(201, headers, set_cookies.clone());

    assert_eq!(
        translated.headers,
        vec![
            TranslatedHeader::Set {
                name: "cache-control".to_owned(),
                value: "private".to_owned(),
            },
            TranslatedHeader::AppendSetCookie(set_cookies[0].clone()),
            TranslatedHeader::AppendSetCookie(set_cookies[1].clone()),
        ]
    );
}
