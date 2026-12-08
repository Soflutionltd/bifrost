use super::*;
use serde_json::json;

fn part(value: serde_json::Value) -> EmailBodyPart {
    serde_json::from_value(value).expect("body part parses")
}

fn to_json(part: &EmailBodyPart) -> serde_json::Value {
    serde_json::to_value(part).expect("body part serializes")
}

fn plain_leaf() -> serde_json::Value {
    json!({"partId": "1", "blobId": "pblob", "type": "text/plain", "headers": [
        {"name": "Content-Type", "value": " text/plain; charset=utf-8; format=flowed"},
        {"name": "Content-Transfer-Encoding", "value": " quoted-printable"}
    ]})
}

fn html_leaf() -> serde_json::Value {
    json!({"partId": "2", "blobId": "hblob", "type": "text/html", "headers": [
        {"name": "Content-Type", "value": " text/html; charset=utf-8"}
    ]})
}

fn logo() -> serde_json::Value {
    json!({"partId": "3", "blobId": "logo", "type": "image/png", "cid": "logo@x", "headers": [
        {"name": "Content-Type", "value": " image/png"},
        {"name": "Content-ID", "value": " <logo@x>"}
    ]})
}

fn pdf() -> serde_json::Value {
    json!({"partId": "4", "blobId": "pdf", "type": "application/pdf", "disposition": "attachment",
    "headers": [
        {"name": "Content-Type", "value": " application/pdf; name=\"q.pdf\""},
        {"name": "Content-Disposition", "value": " attachment; filename=\"q.pdf\""},
        {"name": "Content-Description", "value": " Quarterly"}
    ]})
}

fn multipart(media: &str, children: Vec<serde_json::Value>) -> serde_json::Value {
    json!({"type": media, "headers": [
        {"name": "Content-Type", "value": format!(" {media}; boundary=\"b\"")}
    ], "subParts": children})
}

/// Our own builder's shape: mixed[alternative[plain, html], logo, pdf].
fn builder_draft() -> EmailBodyPart {
    part(multipart(
        "multipart/mixed",
        vec![
            multipart("multipart/alternative", vec![plain_leaf(), html_leaf()]),
            logo(),
            pdf(),
        ],
    ))
}

fn request(text: Option<Option<&str>>, html: Option<Option<&str>>) -> BodyRequest {
    BodyRequest {
        text: text.map(|text| text.map(str::to_string)),
        html: html.map(|html| html.map(str::to_string)),
        replace_attachments: false,
        added: Vec::new(),
    }
}

#[test]
fn a_text_edit_replaces_only_the_plain_leaf_and_carries_the_rest_by_blob() {
    let edit = edit_body(&builder_draft(), request(Some(Some("new text")), None)).unwrap();
    let structure = to_json(&edit.structure);
    assert_eq!(structure["type"], "multipart/mixed");
    let alternative = &structure["subParts"][0];
    assert_eq!(alternative["type"], "multipart/alternative");
    assert_eq!(
        alternative["subParts"][0],
        json!({"partId": "text", "type": "text/plain"})
    );
    // The untouched HTML keeps its blob and its own raw Content-Type, and
    // carries no structured property that would restate the same header.
    assert_eq!(
        alternative["subParts"][1],
        json!({"blobId": "hblob", "header:Content-Type": " text/html; charset=utf-8"})
    );
    assert_eq!(
        structure["subParts"][1],
        json!({"blobId": "logo", "header:Content-Type": " image/png",
            "header:Content-ID": " <logo@x>"})
    );
    assert_eq!(structure["subParts"][2]["blobId"], "pdf");
    assert_eq!(
        structure["subParts"][2]["header:Content-Description"],
        " Quarterly"
    );
    assert_eq!(edit.values["text"].value(), "new text");
    assert_eq!(edit.values.len(), 1);
}

#[test]
fn a_carried_leaf_drops_only_a_known_transfer_encoding() {
    let edit = edit_body(&builder_draft(), request(None, Some(Some("<p>x</p>")))).unwrap();
    let plain = &to_json(&edit.structure)["subParts"][0]["subParts"][0];
    assert_eq!(
        plain,
        &json!({"blobId": "pblob",
            "header:Content-Type": " text/plain; charset=utf-8; format=flowed"})
    );

    let mut odd = plain_leaf();
    odd["headers"][1]["value"] = json!(" x-uuencode");
    let stored = part(multipart("multipart/alternative", vec![odd, html_leaf()]));
    assert!(edit_body(&stored, request(None, Some(Some("<p>x</p>")))).is_err());
}

#[test]
fn plain_text_added_to_an_html_only_draft_wraps_it_in_an_alternative() {
    let stored = part(html_leaf());
    let edit = edit_body(&stored, request(Some(Some("plain")), None)).unwrap();
    let structure = to_json(&edit.structure);
    assert_eq!(structure["type"], "multipart/alternative");
    assert_eq!(structure["subParts"][0]["partId"], "text");
    assert_eq!(structure["subParts"][1]["blobId"], "hblob");
}

#[test]
fn clearing_one_representation_keeps_the_other_and_clearing_both_leaves_empty_text() {
    let stored = builder_draft();
    let edit = edit_body(&stored, request(Some(None), None)).unwrap();
    assert_eq!(to_json(&edit.structure)["subParts"][0]["blobId"], "hblob");

    let edit = edit_body(&stored, request(Some(None), Some(None))).unwrap();
    assert_eq!(
        to_json(&edit.structure)["subParts"][0],
        json!({"partId": "text", "type": "text/plain"})
    );
    assert_eq!(edit.values["text"].value(), "");
}

#[test]
fn an_attachment_list_replaces_attachments_but_keeps_named_inline_resources() {
    let mut body = request(None, None);
    body.replace_attachments = true;
    body.added = vec![EmailBodyPart::new().with_blob_id(crate::core::id::BlobId::new("agenda"))];
    let structure = to_json(&edit_body(&builder_draft(), body).unwrap().structure);
    let blobs = structure["subParts"]
        .as_array()
        .unwrap()
        .iter()
        .skip(1)
        .map(|part| part["blobId"].clone())
        .collect::<Vec<_>>();
    assert_eq!(blobs, vec![json!("logo"), json!("agenda")]);

    // Even new HTML that no longer shows the logo keeps it: no reading of
    // HTML proves a resource unused.
    let mut body = request(None, Some(Some("<p>plain now</p>")));
    body.replace_attachments = true;
    let structure = to_json(&edit_body(&builder_draft(), body).unwrap().structure);
    assert_eq!(structure["subParts"][1]["blobId"], "logo");
    assert_eq!(structure["subParts"].as_array().unwrap().len(), 2);
}

#[test]
fn a_named_attachment_follows_the_list() {
    // A Content-ID does not make a visible attachment survive its removal:
    // keeping it would send bytes the user excluded.
    let mut named_pdf = pdf();
    named_pdf["cid"] = json!("q@x");
    let stored = part(multipart("multipart/mixed", vec![html_leaf(), named_pdf]));
    let mut body = request(None, None);
    body.replace_attachments = true;
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    assert_eq!(structure["blobId"], "hblob", "{structure}");
}

#[test]
fn two_new_parts_claiming_one_content_id_are_refused() {
    let mut body = request(None, None);
    body.replace_attachments = true;
    let new = |blob: &str| {
        EmailBodyPart::new()
            .with_blob_id(crate::core::id::BlobId::new(blob))
            .with_content_id("dup@x")
    };
    body.added = vec![new("a"), new("b")];
    assert!(edit_body(&builder_draft(), body).is_err());
}

#[test]
fn bodies_without_a_single_reading_are_refused() {
    // Trailing prose after an inline image is not an attachment bucket.
    let trailing = part(multipart(
        "multipart/mixed",
        vec![html_leaf(), logo(), html_leaf()],
    ));
    // An inline photo with no Content-ID is body content, not an attachment.
    let mut photo = logo();
    photo.as_object_mut().unwrap().remove("cid");
    let inline_photo = part(multipart("multipart/mixed", vec![html_leaf(), photo]));
    // An attached text file is not the plain body.
    let mut notes = plain_leaf();
    notes["disposition"] = json!("attachment");
    let attached_text = part(multipart("multipart/mixed", vec![notes, pdf()]));
    // A related tree with a root parameter cannot be rebuilt by type.
    let mut related = multipart("multipart/related", vec![html_leaf(), logo()]);
    related["headers"][0]["value"] =
        json!(" multipart/related; type=\"text/html\"; boundary=\"r\"");
    let related = part(related);
    // An alternative carrying its own Content-ID.
    let mut labelled = multipart("multipart/alternative", vec![plain_leaf(), html_leaf()]);
    labelled["headers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "Content-ID", "value": " <alt@x>"}));
    let labelled = part(labelled);
    for stored in [trailing, inline_photo, attached_text, related, labelled] {
        assert!(
            edit_body(&stored, request(Some(Some("x")), None)).is_err(),
            "{stored:?}"
        );
    }
}

#[test]
fn the_splice_keeps_every_untouched_octet_and_drops_whole_fields() {
    let raw = b"From: Me <me@example.test>\r\n\
To: old@example.test,\r\n\tsecond@example.test\r\n\
X-Custom: keep\r\n\
to: lower@example.test\r\n\
Subject: old\r\n\
Content-Type: multipart/related; type=\"text/html\";\r\n boundary=\"r\"\r\n\
\r\n\
--r\r\nbody: not a header\r\n\r\nline\r\n";
    let out = splice_headers(
        raw,
        &["To", "Subject", "Date"],
        &["To: new@example.test".to_string()],
    )
    .unwrap();
    let expected = b"From: Me <me@example.test>\r\n\
X-Custom: keep\r\n\
Content-Type: multipart/related; type=\"text/html\";\r\n boundary=\"r\"\r\n\
To: new@example.test\r\n\
\r\n\
--r\r\nbody: not a header\r\n\r\nline\r\n";
    assert_eq!(
        String::from_utf8_lossy(&out),
        String::from_utf8_lossy(expected)
    );
}

#[test]
fn the_splice_writes_crlf_headers_without_touching_a_bare_lf_body() {
    let out = splice_headers(
        b"Subject: a\nX: b\n\nline one\nline two\n",
        &["Subject"],
        &[],
    )
    .unwrap();
    assert_eq!(out, b"X: b\r\n\r\nline one\nline two\n");
}

#[test]
fn the_splice_accepts_a_header_only_message_and_refuses_an_ambiguous_block() {
    assert_eq!(
        splice_headers(b"Subject: a\r\nX: b", &["Subject"], &[]).unwrap(),
        b"X: b\r\n\r\n"
    );
    for raw in [
        &b" folded first\r\nX: b\r\n\r\n"[..],
        b"X: b\r\nthis is body text\r\n",
        b"\r\nbody only",
        // A lone CR ending the input is not a separator on a write path.
        b"Subject: a\r\n\r",
    ] {
        assert!(splice_headers(raw, &[], &[]).is_err(), "{raw:?}");
    }
}

#[test]
fn written_fields_follow_the_patch_and_write_nothing_for_a_clear() {
    let mut patch = DraftPatch::default();
    patch.from = Some(None);
    patch.to = Some(vec![bifrost_types::Address {
        name: Some("Ann".into()),
        address: "ann@example.test".into(),
    }]);
    patch.cc = Some(Vec::new());
    patch.subject = Some(Some("Hello".into()));
    patch.in_reply_to = Some(Some("<parent@x>".into()));
    let fields =
        written_header_fields(&patch, "new@example.test", "Thu, 3 Dec 2026 10:00:00 +0000")
            .unwrap();
    assert_eq!(
        fields,
        vec![
            "Date: Thu, 3 Dec 2026 10:00:00 +0000".to_string(),
            "Message-ID: <new@example.test>".to_string(),
            "To: Ann <ann@example.test>".to_string(),
            "Subject: Hello".to_string(),
            "In-Reply-To: <parent@x>".to_string(),
        ]
    );
    assert_eq!(
        patched_header_names(&patch),
        vec!["From", "To", "Cc", "Subject", "In-Reply-To"]
    );
}

// Each entry is bracketed by stripping exactly the one pair the shared entry
// rule judged, so "<<a>>" keeps an id rather than vanishing into a clear.
#[test]
fn written_references_bracket_each_entry_once() {
    let mut patch = DraftPatch::default();
    patch.references = Some(vec!["<a@x>".into(), "b@x".into(), "<<c@x>>".into()]);
    let fields =
        written_header_fields(&patch, "new@example.test", "Thu, 3 Dec 2026 10:00:00 +0000")
            .unwrap();
    assert_eq!(
        fields.last().map(String::as_str),
        Some("References: <a@x> <b@x> <<c@x>>")
    );
}

#[test]
fn a_structured_replacement_carries_unpatched_top_level_fields_raw() {
    let stored = [
        ("From", " Me <me@example.test>"),
        ("Subject", " old"),
        ("X-Custom", " one"),
        ("Date", " Thu, 1 Jan 2026 00:00:00 +0000"),
        ("Message-ID", " <old@x>"),
        ("MIME-Version", " 1.0"),
        ("Content-Type", " multipart/mixed; boundary=\"b\""),
        ("x-custom", " two"),
    ]
    .map(|(name, value)| EmailHeader::new(name.to_string(), value.to_string()));
    let carried = carried_top_level_headers(&stored, &["subject"])
        .into_iter()
        .map(|(header, value)| {
            (
                header.to_string(),
                serde_json::to_value(value).expect("header value serializes"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        carried,
        vec![
            ("header:From".to_string(), json!(" Me <me@example.test>")),
            ("header:X-Custom:all".to_string(), json!([" one", " two"])),
        ]
    );
}

#[test]
fn a_nested_multipart_with_its_own_fields_is_refused_but_the_root_may_hold_message_fields() {
    let mut nested = multipart("multipart/alternative", vec![plain_leaf(), html_leaf()]);
    nested["headers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "X-Vendor", "value": " 1"}));
    let stored = part(multipart("multipart/mixed", vec![nested, pdf()]));
    assert!(edit_body(&stored, request(Some(Some("x")), None)).is_err());

    let mut root = multipart("multipart/mixed", vec![html_leaf(), pdf()]);
    root["headers"].as_array_mut().unwrap().extend([
        json!({"name": "From", "value": " Me <me@example.test>"}),
        json!({"name": "MIME-Version", "value": " 1.0"}),
    ]);
    assert!(edit_body(&part(root), request(Some(Some("x")), None)).is_ok());
}

#[test]
fn a_carried_root_leaf_keeps_only_its_content_fields() {
    let mut leaf = html_leaf();
    leaf["headers"].as_array_mut().unwrap().extend([
        json!({"name": "From", "value": " Me <me@example.test>"}),
        json!({"name": "Content-Language", "value": " nb"}),
    ]);
    let edit = edit_body(&part(leaf), request(Some(Some("plain")), None)).unwrap();
    assert_eq!(
        to_json(&edit.structure)["subParts"][1],
        json!({"blobId": "hblob", "header:Content-Type": " text/html; charset=utf-8",
            "header:Content-Language": " nb"})
    );
}

#[test]
fn a_content_id_superseded_by_a_new_part_keeps_the_stored_location() {
    // A new part takes over the Content-ID, but the HTML also uses the
    // stored part by its Content-Location, which nothing replaced.
    let mut located = logo();
    located["headers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "Content-Location", "value": " logo.png"}));
    let stored = part(multipart("multipart/mixed", vec![html_leaf(), located]));
    let mut body = request(None, None);
    body.replace_attachments = true;
    body.added = vec![
        EmailBodyPart::new()
            .with_blob_id(crate::core::id::BlobId::new("newlogo"))
            .with_content_id("logo@x"),
    ];
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    assert_eq!(structure["subParts"][1]["blobId"], "logo");
    // Kept for its location only: the new part alone answers `cid:logo@x`.
    assert!(
        structure["subParts"][1].get("header:Content-ID").is_none(),
        "{structure}"
    );
    assert_eq!(
        structure["subParts"][1]["header:Content-Location"],
        " logo.png"
    );
    assert_eq!(structure["subParts"][2]["blobId"], "newlogo");

    // The part kept by its location alone is still an attachment to the
    // next edit of the saved draft.
    let mut kept = logo();
    kept.as_object_mut().unwrap().remove("cid");
    kept["headers"] = json!([
        {"name": "Content-Type", "value": " image/png"},
        {"name": "Content-Location", "value": " logo.png"}
    ]);
    let saved = part(multipart("multipart/mixed", vec![html_leaf(), kept]));
    assert!(edit_body(&saved, request(Some(Some("x")), None)).is_ok());

    // Referenced only by the replaced Content-ID: the new part replaces it.
    let stored = part(multipart("multipart/mixed", vec![html_leaf(), logo()]));
    let mut body = request(None, None);
    body.replace_attachments = true;
    body.added = vec![
        EmailBodyPart::new()
            .with_blob_id(crate::core::id::BlobId::new("newlogo"))
            .with_content_id("<logo@x>"),
    ];
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    assert_eq!(structure["subParts"].as_array().unwrap().len(), 2);
    assert_eq!(structure["subParts"][1]["blobId"], "newlogo");
}

#[test]
fn a_superseded_content_id_without_a_location_is_replaced_and_a_located_resource_kept() {
    let mut body = request(None, None);
    body.replace_attachments = true;
    body.added = vec![
        EmailBodyPart::new()
            .with_blob_id(crate::core::id::BlobId::new("newlogo"))
            .with_content_id("<logo@x>"),
    ];
    let stored = part(multipart("multipart/mixed", vec![html_leaf(), logo()]));
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    assert_eq!(structure["subParts"].as_array().unwrap().len(), 2);
    assert_eq!(structure["subParts"][1]["blobId"], "newlogo");

    // An inline resource named only by its location survives the list.
    let chart = json!({"partId": "5", "blobId": "chart", "type": "image/png", "headers": [
        {"name": "Content-Type", "value": " image/png"},
        {"name": "Content-Location", "value": " chart.png"}
    ]});
    let stored = part(multipart(
        "multipart/mixed",
        vec![html_leaf(), chart, pdf()],
    ));
    let mut body = request(None, None);
    body.replace_attachments = true;
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    assert_eq!(structure["subParts"][1]["blobId"], "chart");
    assert_eq!(
        structure["subParts"].as_array().unwrap().len(),
        2,
        "pdf dropped"
    );
}

#[test]
fn a_nested_leaf_left_alone_keeps_its_own_fields_inside_a_wrapper() {
    let mut nested = plain_leaf();
    nested["headers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "Subject", "value": " part subject"}));
    let stored = part(multipart("multipart/mixed", vec![nested, pdf()]));
    let mut body = request(None, None);
    body.replace_attachments = true;
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    // Promoted to the root it would restate Subject beside the message's.
    assert_eq!(structure["type"], "multipart/mixed", "{structure}");
    assert_eq!(structure["subParts"].as_array().unwrap().len(), 1);
    assert_eq!(structure["subParts"][0]["blobId"], "pblob");
    assert_eq!(structure["subParts"][0]["header:Subject"], " part subject");

    // With only Content-* fields it can become the root itself.
    let stored = part(multipart("multipart/mixed", vec![plain_leaf(), pdf()]));
    let mut body = request(None, None);
    body.replace_attachments = true;
    let structure = to_json(&edit_body(&stored, body).unwrap().structure);
    assert_eq!(structure["blobId"], "pblob", "{structure}");

    // Beside an attachment it stays nested and keeps its own fields.
    let mut nested = plain_leaf();
    nested["headers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "X-Part", "value": " 1"}));
    let stored = part(multipart("multipart/mixed", vec![nested, pdf()]));
    let structure = to_json(
        &edit_body(&stored, request(None, Some(Some("<p>x</p>"))))
            .unwrap()
            .structure,
    );
    assert_eq!(
        structure["subParts"][0]["subParts"][0]["header:X-Part"],
        " 1"
    );
}

#[test]
fn a_stylesheet_named_by_a_content_id_is_an_attachment() {
    let css = json!({"partId": "6", "blobId": "css", "type": "text/css", "cid": "style@x",
        "headers": [{"name": "Content-Type", "value": " text/css"}]});
    let stored = part(multipart("multipart/mixed", vec![html_leaf(), css]));
    let edit = edit_body(&stored, request(Some(Some("x")), None)).unwrap();
    assert_eq!(to_json(&edit.structure)["subParts"][1]["blobId"], "css");
}

#[test]
fn a_named_non_text_leaf_is_an_attachment() {
    let mut named = logo();
    named.as_object_mut().unwrap().remove("cid");
    named["name"] = json!("photo.png");
    let stored = part(multipart("multipart/mixed", vec![html_leaf(), named]));
    let edit = edit_body(&stored, request(Some(Some("x")), None)).unwrap();
    assert_eq!(to_json(&edit.structure)["subParts"][1]["blobId"], "logo");
}

/// A part id is trusted only when it names one part of the whole tree: a
/// container reusing an attachment's id, or a leaf with none, establishes
/// no removable occurrence at all.
#[test]
fn removable_occurrences_need_unique_part_ids_across_the_whole_tree() {
    assert_eq!(editable_occurrences(&builder_draft()).unwrap().len(), 2);
    let mut shadowed = multipart("multipart/alternative", vec![plain_leaf(), html_leaf()]);
    shadowed["partId"] = json!("3");
    let stored = part(multipart("multipart/mixed", vec![shadowed, logo(), pdf()]));
    assert!(editable_occurrences(&stored).is_err());
    let mut anonymous = logo();
    anonymous.as_object_mut().unwrap().remove("partId");
    let stored = part(multipart(
        "multipart/mixed",
        vec![
            multipart("multipart/alternative", vec![plain_leaf(), html_leaf()]),
            anonymous,
        ],
    ));
    assert!(editable_occurrences(&stored).is_err());
}

/// Removal drops exactly the named part and leaves the body alone; with
/// nothing left beside it the body becomes the root again.
#[test]
fn a_removed_part_is_dropped_before_the_list_rules() {
    let edit = edit_body_removing(
        &builder_draft(),
        request(None, None),
        vec!["3".to_string(), "4".to_string()],
    )
    .unwrap();
    assert_eq!(to_json(&edit.structure)["type"], "multipart/alternative");
}
