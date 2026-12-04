use super::{MediaType, is_boundary};

fn canonical(value: &str) -> String {
    MediaType::parse(value).unwrap().to_string()
}

#[test]
fn legal_spellings_parse_to_the_canonical_form() {
    assert_eq!(canonical("text/plain"), "text/plain");
    assert_eq!(
        canonical("Text/HTML; Charset=\"UTF-8\""),
        "text/html; charset=utf-8"
    );
    assert_eq!(canonical("application/pdf (invoice)"), "application/pdf");
    assert_eq!(
        canonical("text/plain;\tcharset=us-ascii"),
        "text/plain; charset=us-ascii"
    );
    assert_eq!(
        canonical("text/plain; example=\"\""),
        "text/plain; example=\"\""
    );
    assert_eq!(
        canonical("multipart/mixed; x=\"a\\\"; boundary=b\""),
        "multipart/mixed; x=\"a\\\"; boundary=b\""
    );
    assert_eq!(
        canonical("text/plain (a (nested) comment) ; (c) charset = (d) utf-8 (e)"),
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        canonical("application/linkset+json; profile=x"),
        "application/linkset+json; profile=x"
    );
}

#[test]
fn a_fold_inside_a_quoted_value_keeps_its_tab() {
    let parsed = MediaType::parse("text/plain;\r\n x=\"a\r\n\tb\"").unwrap();
    assert_eq!(parsed.param("x"), Some("a\tb"));
}

#[test]
fn malformed_media_types_are_refused() {
    for bad in [
        "",
        "text",
        "application/",
        "/plain",
        "text/plain;",
        "text/plain; charset",
        "text/plain; charset=",
        "text/plain; =x",
        "te(c)xt/plain",
        "text/plain x",
        "text/plain; a=\"unterminated",
        "text/plain (unterminated",
        "text/pl\u{e4}in",
        "text/plain;\r\ncharset=x",
        "text/plain; a=b\nc",
        "text/plain; charset=a; Charset=b",
    ] {
        assert!(MediaType::parse(bad).is_err(), "{bad:?} parsed");
    }
}

#[test]
fn rfc2231_families_resolve_one_way_only() {
    for good in [
        "text/plain; title*=utf-8''%C3%A9t%C3%A9",
        "text/plain; name*=utf-8'en'x",
        "text/plain; t*0*=utf-8''a; t*1*=; t*2=\"c d\"",
        "text/plain; t*1=b; t*0=a",
    ] {
        let parsed = MediaType::parse(good).unwrap();
        assert_eq!(MediaType::parse(&parsed.to_string()).unwrap(), parsed);
    }
    for bad in [
        "text/plain; x*0=a; x*0*=utf-8''b",
        "text/plain; x*=utf-8''a; x*0*=utf-8''b; x*1*=c",
        "text/plain; x*1=a",
        "text/plain; x*0=a; x*2=b",
        "text/plain; x*01=a",
        "text/plain; x*=\"quoted\"",
        "text/plain; x*=no-quotes-prefix",
        "text/plain; x*=utf-8''%G1",
        "text/plain; *=a",
        "text/plain; x**=a",
        "text/plain; charset=us-ascii; charset*0=utf-8",
        "text/plain; charset*0=utf-8; charset=us-ascii",
        "text/plain; bad%name*=utf-8''value",
        "text/plain; bad'name*0=value",
        "text/plain; title*=utf-8'en!us'value",
        "text/plain; title*=utf-8'en--us'value",
        "text/plain; title*=utf-8'123'value",
        "text/plain; title*=utf-8'en-abcdefghi'value",
        "text/plain; charset=us-ascii; charset*=utf-8''utf-8",
        "text/plain; title=fallback; title*=utf-8'en'x",
        "text/plain; name=fallback; name*=utf-8'en'x",
        "text/plain; title*=utf-8'e1'value",
        "text/plain; bad%name=x",
    ] {
        assert!(MediaType::parse(bad).is_err(), "{bad:?} parsed");
    }
}

#[test]
fn boundary_replacement_owns_the_whole_family() {
    assert!(MediaType::parse("multipart/mixed; boundary=a; boundary*=utf-8''b").is_err());
    let parsed = MediaType::parse("multipart/mixed; x=y; boundary*=utf-8''b").unwrap();
    assert!(parsed.multipart_boundary().is_err());
    let fixed = parsed.with_boundary("new").unwrap();
    assert_eq!(fixed.to_string(), "multipart/mixed; boundary=new; x=y");
    assert_eq!(fixed.multipart_boundary(), Ok("new"));
    assert!(parsed.with_boundary("ends in space ").is_err());
}

#[test]
fn multipart_framing_needs_one_plain_boundary() {
    for bad in [
        "multipart/mixed",
        "multipart/mixed; boundary=\"\"",
        "multipart/mixed; boundary=\"ends in space \"",
        "text/plain; boundary=a",
    ] {
        assert!(
            MediaType::parse(bad).unwrap().multipart_boundary().is_err(),
            "{bad:?} framed"
        );
    }
    assert_eq!(
        MediaType::parse("multipart/mixed; boundary=\"a b\"")
            .unwrap()
            .multipart_boundary(),
        Ok("a b")
    );
    assert!(is_boundary(&"a".repeat(70)));
    assert!(!is_boundary(&"a".repeat(71)));
}
