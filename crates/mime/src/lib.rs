//! `bifrost-mime` - RFC 5322 / MIME for the bifrost workspace.
//!
//! The tolerant inbound parser, header and transfer decoding, body
//! selection, and the outbound renderer the account crates compose through.
//! It sits above `bifrost-types` (it renders a `SendRequest` and reports
//! `AccountError`), so crates that only need the account contract do not
//! compile MIME. Inbound parsing is deliberately tolerant and is never an
//! outbound validator; the one exception is the address grammar, whose
//! strict entry point ([`parse_mailbox_list_strict`]) is what bifrost-smtp
//! constructs mailboxes through, so a single grammar serves both directions.
//! The outbound Content-Type grammar is its own strict module,
//! [`media_type`].

#![forbid(unsafe_code)]

mod address;
mod charset;
pub mod entity;
mod header;
mod limits;
pub mod media_type;
mod params;
mod parse;
mod render;
mod select;
mod transfer;
mod wire;
mod words;
mod writer;

pub use address::{
    AddrSpec, parse_addr_spec, parse_address_list, parse_address_list_checked,
    parse_mailbox_list_strict,
};
pub use header::{HeaderMap, HeaderSplit, first_message_id, split_header_block};
pub use limits::{Defect, MimeLimits};
pub use params::{
    ContentType, decode_rfc2231_params, parameter_is_repeated, parse_content_type,
    parse_disposition,
};
pub use parse::{MimePart, ParsedMessage, PartBody, parse_message, parse_message_with_limits};
pub use render::{
    ComposedMessage, RenderedMessage, SubmissionEnvelope, format_rfc5322_date, generate_message_id,
    message_id_domain, render_rfc5322, send_request_to_rfc5322,
};
pub use select::{DecodedAttachment, DecodedBody, SelectOptions, select_body, select_body_with};
pub use transfer::TransferEncoding;
pub use wire::{
    InvalidWireMessage, Unclassifiable, WireRequirements, scan_wire_requirements,
    validate_wire_message,
};
pub use words::decode_encoded_words;

pub use writer::{HeaderValue, format_address, write_header};

#[cfg(test)]
mod writer_tests;
