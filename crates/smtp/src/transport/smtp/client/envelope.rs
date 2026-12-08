//! Pure envelope validation and construction shared by every send adapter.
//! Commands are built before MAIL FROM opens a transaction, so local errors
//! cannot return a connection to the pool with a half-open transaction.

#[cfg(feature = "account-error")]
use super::core::BodyKind;
use super::smtp_data_size;
#[cfg(feature = "account-error")]
use crate::transport::smtp::batch::{SendProgress, SmtpBatchRecipient};
#[cfg(feature = "account-error")]
use crate::transport::smtp::{
    Dialect,
    commands::build_recipient_commands,
    error::{SmtpCommandPhase, SmtpTransmissionState},
};
use crate::{
    address::{Address, Envelope},
    transport::smtp::{
        commands::{Mail, Rcpt, build_transaction_commands},
        error,
        error::Error,
        extension::{
            DeliverByMode, Extension, FutureReleaseParameter, MailBodyParameter, MailKeyword,
            MailParameter, RcptParameter, SendOptions, ServerInfo,
            addresses_match_for_recipient_options,
        },
    },
};
#[cfg(feature = "account-error")]
use std::borrow::Cow;

/// Whether a direct DATA send must go over BDAT instead: the message
/// declares `binary` content, which needs BODY=BINARYMIME (RFC 3030 section
/// 3). The user expects the attachment to arrive intact and does not care
/// which command carried it, so the switch is silent; the BDAT path still
/// refuses before MAIL FROM without CHUNKING or BINARYMIME. An
/// unclassifiable message stays on DATA, where envelope construction
/// refuses it.
pub(super) fn needs_bdat(email: &[u8]) -> bool {
    bifrost_mime::scan_wire_requirements(email).is_ok_and(|wire| wire.binary)
}

/// A batch send ready for the wire: commands, recipient ledger, the body
/// framing chosen from the server's capabilities, and the exact payload that
/// framing writes (the bytes SIZE was computed from).
#[cfg(feature = "account-error")]
pub(super) struct BatchPlan<'e> {
    pub(super) mail: Mail,
    pub(super) recipients: Vec<Rcpt>,
    pub(super) progress: SendProgress,
    pub(super) body: BodyKind,
    pub(super) payload: Cow<'e, [u8]>,
}

pub(super) struct EnvelopeBuilder<'a> {
    pub(super) server_info: &'a ServerInfo,
    pub(super) encrypted: bool,
}

impl EnvelopeBuilder<'_> {
    pub(super) fn build_envelope(
        &self,
        envelope: &Envelope,
        email: &[u8],
        options: &SendOptions,
        allow_binary_mime: bool,
    ) -> Result<(Mail, Vec<Rcpt>), Error> {
        let recipients: Vec<_> = envelope.to().iter().collect();
        let mail_options = self.mail_options(
            envelope.has_non_ascii_addresses(),
            email,
            options,
            allow_binary_mime,
        )?;
        let rcpt_options = self.rcpt_options(&recipients, options)?;
        build_transaction_commands(envelope, mail_options, &rcpt_options)
    }

    /// Validate and build a batch send, choosing its body framing.
    ///
    /// A batch goes over `BDAT ... LAST` whenever the server advertises
    /// CHUNKING (RFC 3030): no 354 round trip, no dot transparency, and the
    /// only path that can carry BODY=BINARYMIME, so a binary attachment
    /// reaches its recipients intact instead of being refused. Without
    /// CHUNKING the batch keeps DATA and a binary message is refused before
    /// MAIL FROM. The payload is prepared here, once, so SIZE and the bytes
    /// written are the same bytes: a non-binary message lacking a final
    /// CRLF gets one, as the DATA writer would have supplied, while a
    /// binary one (by scan or by an explicit BODY=BINARYMIME) is sent
    /// byte-exact.
    #[cfg(feature = "account-error")]
    pub(super) fn build_batch<'e>(
        &self,
        protocol: Dialect,
        from: Option<Address>,
        recipients: Vec<SmtpBatchRecipient>,
        email: &'e [u8],
        options: &SendOptions,
    ) -> Result<BatchPlan<'e>, (Error, SendProgress)> {
        let progress = SendProgress::new(protocol, recipients);
        let bdat = self.server_info.supports_chunking();
        let body = if bdat { BodyKind::Bdat } else { BodyKind::Data };
        let binary = needs_bdat(email)
            || options.mail_parameters().iter().any(|parameter| {
                matches!(
                    parameter,
                    MailParameter::Body(MailBodyParameter::BinaryMime)
                )
            });
        let payload: Cow<'e, [u8]> = if bdat && !binary && !email.ends_with(b"\r\n") {
            let mut owned = Vec::with_capacity(email.len() + 2);
            owned.extend_from_slice(email);
            owned.extend_from_slice(b"\r\n");
            Cow::Owned(owned)
        } else {
            Cow::Borrowed(email)
        };
        let addresses: Vec<_> = progress.recipients.iter().map(|r| &r.address).collect();
        let rcpt_options_all = self.rcpt_options(&addresses, options).map_err(|error| {
            (
                error
                    .with_attempt(SmtpTransmissionState::Unsent)
                    .with_phase(SmtpCommandPhase::RcptTo),
                progress.clone(),
            )
        })?;

        let has_non_ascii =
            Envelope::addresses_need_smtputf8(from.iter().chain(addresses.iter().copied()));
        let mail_options = self
            .mail_options(has_non_ascii, &payload, options, bdat)
            .map_err(|error| {
                (
                    error
                        .with_attempt(SmtpTransmissionState::Unsent)
                        .with_phase(SmtpCommandPhase::MailFrom),
                    progress.clone(),
                )
            })?;

        let mail_cmd = Mail::new(from, mail_options).map_err(|error| {
            (
                error
                    .with_attempt(SmtpTransmissionState::Unsent)
                    .with_phase(SmtpCommandPhase::MailFrom),
                progress.clone(),
            )
        })?;
        let rcpt_cmds = build_recipient_commands(
            progress.recipients.iter().map(|r| r.address.clone()),
            &rcpt_options_all,
        )
        .map_err(|e| (e, progress.clone()))?;

        Ok(BatchPlan {
            mail: mail_cmd,
            recipients: rcpt_cmds,
            progress,
            body,
            payload,
        })
    }

    fn rcpt_options_single(
        &self,
        addr: &Address,
        options: &SendOptions,
    ) -> Result<Vec<RcptParameter>, Error> {
        let parameters = options.rcpt_parameters_for(addr);
        for parameter in &parameters {
            self.validate_rcpt_parameter(parameter)?;
        }
        Ok(parameters)
    }

    fn rcpt_options(
        &self,
        recipients: &[&Address],
        options: &SendOptions,
    ) -> Result<Vec<Vec<RcptParameter>>, Error> {
        for (recipient, _) in options.recipient_parameters() {
            if !recipients.iter().any(|batch_recipient| {
                addresses_match_for_recipient_options(recipient, batch_recipient)
            }) {
                return Err(error::invalid_input(
                    "recipient-specific RCPT parameters do not match an envelope recipient",
                ));
            }
        }

        recipients
            .iter()
            .map(|recipient| self.rcpt_options_single(recipient, options))
            .collect()
    }

    fn mail_options(
        &self,
        has_non_ascii: bool,
        email: &[u8],
        options: &SendOptions,
        allow_binary_mime: bool,
    ) -> Result<Vec<MailParameter>, Error> {
        let mut mail_options = vec![];
        let message_size = if allow_binary_mime {
            email.len()
        } else {
            smtp_data_size(email)
        };

        let has_smtputf8 = options
            .mail_parameters()
            .iter()
            .any(|parameter| matches!(parameter, MailParameter::SmtpUtfEight));
        let body_parameter =
            options
                .mail_parameters()
                .iter()
                .find_map(|parameter| match parameter {
                    MailParameter::Body(body) => Some(body),
                    _ => None,
                });

        // Users expect a malformed message to fail before submission rather
        // than arrive corrupted or be retried as a server failure. Check the
        // actual octets as well as the MIME requirements, without rewriting
        // the caller's message or treating malformed text as binary.
        let wire = bifrost_mime::validate_wire_message(
            email,
            matches!(body_parameter, Some(MailBodyParameter::BinaryMime)),
        )
        .map_err(|invalid| error::invalid_input(invalid.to_string()))?;

        if (has_non_ascii || wire.utf8_headers) && !has_smtputf8 {
            if !self.server_info.supports_feature(Extension::SmtpUtfEight) {
                return Err(error::feature_unsupported(if has_non_ascii {
                    "Envelope contains non-ascii chars but server does not support SMTPUTF8"
                } else {
                    "Message has internationalized headers but server does not support SMTPUTF8"
                }));
            }
            mail_options.push(MailParameter::SmtpUtfEight);
        }

        if wire.binary {
            // A user sending a binary attachment expects it to arrive
            // intact; DATA would expose it to line-oriented relays, so the
            // send is refused before MAIL FROM rather than corrupted.
            if !allow_binary_mime {
                return Err(error::feature_unsupported(
                    "a message declaring binary content needs BDAT with BODY=BINARYMIME, but the server does not advertise CHUNKING",
                ));
            }
            match body_parameter {
                Some(MailBodyParameter::BinaryMime) => {}
                Some(_) => {
                    return Err(error::invalid_input(
                        "a message declaring binary content needs BODY=BINARYMIME, not another BODY",
                    ));
                }
                None => {
                    if !self.server_info.supports_binary_mime() {
                        return Err(error::feature_unsupported(
                            "Message declares binary content but server does not support BINARYMIME",
                        ));
                    }
                    mail_options.push(MailParameter::Body(MailBodyParameter::BinaryMime));
                }
            }
        } else if !email.is_ascii() && body_parameter.is_none() {
            if !self.server_info.supports_feature(Extension::EightBitMime) {
                return Err(error::feature_unsupported(
                    "Message contains non-ascii chars but server does not support 8BITMIME",
                ));
            }
            mail_options.push(MailParameter::Body(MailBodyParameter::EightBitMime));
        }

        if self.server_info.supports_size()
            && !options
                .mail_parameters()
                .iter()
                .any(|parameter| matches!(parameter, MailParameter::Size(_)))
        {
            if self
                .server_info
                .size_limit()
                .is_some_and(|limit| message_size > limit)
            {
                return Err(error::invalid_input(
                    "Message is larger than the server-advertised SIZE limit",
                ));
            }
            mail_options.push(MailParameter::Size(message_size));
        }

        for parameter in options.mail_parameters() {
            self.validate_mail_parameter(
                parameter,
                message_size,
                email.is_ascii(),
                allow_binary_mime,
            )?;
            mail_options.push(parameter.clone());
        }

        // Compare emitted keywords, including custom aliases and inferred options.
        // No MAIL keyword may occur twice, regardless of ASCII case or value.
        let mut keywords = std::collections::HashSet::new();
        for parameter in &mail_options {
            let keyword = parameter.keyword().as_str();
            if !keywords.insert(keyword.to_ascii_uppercase()) {
                return Err(error::invalid_input("duplicate MAIL parameter keyword"));
            }
        }
        Ok(mail_options)
    }

    fn validate_mail_parameter(
        &self,
        parameter: &MailParameter,
        message_size: usize,
        message_is_ascii: bool,
        allow_binary_mime: bool,
    ) -> Result<(), Error> {
        parameter.validate_syntax()?;

        match parameter {
            MailParameter::Body(MailBodyParameter::SevenBit) => {
                if message_is_ascii {
                    Ok(())
                } else {
                    Err(error::invalid_input(
                        "BODY=7BIT cannot be used with non-ASCII message content",
                    ))
                }
            }
            MailParameter::Body(MailBodyParameter::EightBitMime) => {
                if self.server_info.supports_feature(Extension::EightBitMime) {
                    Ok(())
                } else {
                    Err(error::feature_unsupported(
                        "BODY=8BITMIME requires server 8BITMIME support",
                    ))
                }
            }
            MailParameter::Body(MailBodyParameter::BinaryMime) => {
                if !allow_binary_mime {
                    return Err(error::invalid_input(
                        "BODY=BINARYMIME requires a BDAT send path",
                    ));
                }
                if self.server_info.supports_binary_mime() {
                    Ok(())
                } else {
                    Err(error::feature_unsupported(
                        "BODY=BINARYMIME requires server BINARYMIME support",
                    ))
                }
            }
            MailParameter::Size(size) => {
                // Explicit SIZE needs advertisement just as inferred SIZE does.
                if !self.server_info.supports_size() {
                    return Err(error::feature_unsupported(
                        "SIZE requires server SIZE support",
                    ));
                }
                if self
                    .server_info
                    .size_limit()
                    .is_some_and(|limit| *size > limit || message_size > limit)
                {
                    Err(error::invalid_input(
                        "Message is larger than the server-advertised SIZE limit",
                    ))
                } else {
                    Ok(())
                }
            }
            MailParameter::SmtpUtfEight => {
                if self.server_info.supports_feature(Extension::SmtpUtfEight) {
                    Ok(())
                } else {
                    Err(error::feature_unsupported(
                        "SMTPUTF8 requires server SMTPUTF8 support",
                    ))
                }
            }
            MailParameter::RequireTls => {
                if !self.server_info.supports_require_tls() {
                    return Err(error::feature_unsupported(
                        "REQUIRETLS requires server REQUIRETLS support",
                    ));
                }
                if !self.encrypted {
                    return Err(error::policy(
                        "REQUIRETLS requires an encrypted SMTP connection",
                    ));
                }
                Ok(())
            }
            MailParameter::FutureRelease(value) => {
                if !self.server_info.supports_future_release() {
                    return Err(error::feature_unsupported(
                        "FUTURERELEASE requires server FUTURERELEASE support",
                    ));
                }
                match value {
                    FutureReleaseParameter::HoldFor(seconds)
                        if self
                            .server_info
                            .future_release_max_interval()
                            .is_some_and(|limit| *seconds > limit) =>
                    {
                        return Err(error::parameter_over_limit(
                            "HOLDFOR exceeds the server-advertised FUTURERELEASE limit",
                        ));
                    }
                    _ => {}
                }
                Ok(())
            }
            MailParameter::DeliverBy(value) => {
                if !self.server_info.supports_deliver_by() {
                    return Err(error::feature_unsupported(
                        "BY requires server DELIVERBY support",
                    ));
                }
                if value.mode() == DeliverByMode::Return
                    && value.seconds() > 0
                    && self
                        .server_info
                        .deliver_by_minimum()
                        .is_some_and(|minimum| value.seconds() < minimum)
                {
                    return Err(error::invalid_input(
                        "BY return deadline is below the server-advertised DELIVERBY minimum",
                    ));
                }
                Ok(())
            }
            MailParameter::MtPriority(_) => {
                if self.server_info.supports_mt_priority() {
                    Ok(())
                } else {
                    Err(error::feature_unsupported(
                        "MT-PRIORITY requires server MT-PRIORITY support",
                    ))
                }
            }
            MailParameter::DsnReturn(_) | MailParameter::EnvelopeId(_) => {
                if self.server_info.supports_dsn() {
                    Ok(())
                } else {
                    Err(error::feature_unsupported(
                        "DSN MAIL parameters require server DSN support",
                    ))
                }
            }
            MailParameter::Other { keyword, .. } | MailParameter::OtherRaw { keyword, .. } => {
                Self::validate_custom_mail_keyword(keyword)
            }
        }
    }

    fn validate_custom_mail_keyword(keyword: &str) -> Result<(), Error> {
        // The generic variants are for extensions without a typed representation.
        // Letting them spell a standard MAIL keyword skips the capability and value
        // checks above, such as the SIZE advertisement and limit checks.
        if MailKeyword::is_typed(keyword) {
            return Err(error::invalid_input(format!(
                "standard MAIL parameter {keyword} must use its typed variant"
            )));
        }

        Ok(())
    }

    fn validate_rcpt_parameter(&self, parameter: &RcptParameter) -> Result<(), Error> {
        parameter.validate_syntax()?;

        match parameter {
            RcptParameter::Notify(_) | RcptParameter::OriginalRecipient { .. } => {
                if self.server_info.supports_dsn() {
                    Ok(())
                } else {
                    Err(error::feature_unsupported(
                        "DSN RCPT parameters require server DSN support",
                    ))
                }
            }
            RcptParameter::Other { .. } => Ok(()),
        }
    }
}

#[cfg(all(test, feature = "account-error"))]
mod tests {
    use super::*;
    use crate::transport::smtp::{
        extension::{DsnNotify, DsnReturn},
        response::parse_response,
    };
    use bifrost_types::error::BatchItemId;

    fn server(reply: &str) -> ServerInfo {
        let (_, response) = parse_response(reply).unwrap();
        ServerInfo::from_response(&response).unwrap()
    }

    fn envelope() -> Envelope {
        Envelope::new(
            Some("sender@example.com".parse().unwrap()),
            vec!["recipient@example.com".parse().unwrap()],
        )
        .unwrap()
    }

    // Exercise the public construction paths, not only the validation helper:
    // direct DATA/BDAT and SMTP/LMTP batch sends must share each refusal.
    fn rejects(info: &ServerInfo, options: &SendOptions, body: &[u8], message: &str) {
        let builder = EnvelopeBuilder {
            server_info: info,
            encrypted: false,
        };
        let envelope = envelope();
        for binary in [false, true] {
            let error = builder
                .build_envelope(&envelope, body, options, binary)
                .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        for protocol in [Dialect::Smtp, Dialect::Lmtp] {
            let recipients = vec![SmtpBatchRecipient {
                id: BatchItemId("recipient".to_owned()),
                address: envelope.to()[0].clone(),
            }];
            let Err((error, progress)) = builder.build_batch(
                protocol,
                envelope.from().cloned(),
                recipients,
                body,
                options,
            ) else {
                panic!("invalid options must fail before MAIL FROM");
            };
            assert!(error.to_string().contains(message), "{error}");
            assert_eq!(error.phase(), Some(SmtpCommandPhase::MailFrom));
            assert_eq!(error.attempt(), Some(SmtpTransmissionState::Unsent));
            assert_eq!(progress.recipients.len(), 1);
        }
    }

    #[test]
    fn malformed_wire_octets_are_refused_on_every_send_path() {
        let info = server(
            "250-smtp.example\r\n250-CHUNKING\r\n250-BINARYMIME\r\n250-8BITMIME\r\n250 SMTPUTF8\r\n",
        );
        let options = SendOptions::new();
        let mut long_line = b"Subject: test\r\n\r\n".to_vec();
        long_line.extend_from_slice(&[b'.'; 998]);
        let builder = EnvelopeBuilder {
            server_info: &info,
            encrypted: false,
        };
        builder
            .build_envelope(&envelope(), &long_line, &options, false)
            .unwrap();
        long_line.push(b'.');

        for (email, reason) in [
            (b"Subject: test\r\n\r\na\0b".as_slice(), "NUL octet"),
            (b"Subject: test\r\n\r\na\rb", "bare CR or LF"),
            (b"Subject: test\r\n\r\na\nb", "bare CR or LF"),
            (long_line.as_slice(), "longer than 998 octets"),
            (b"Subject: caf\xe9\r\n\r\nbody", "invalid UTF-8"),
            (
                b"Content-Type: multipart/mixed; boundary=b\r\n\r\n\
                  --b\r\nContent-Type: message/global-headers\r\n\r\n\
                  Subject: caf\xe9\r\n--b--\r\n",
                "invalid UTF-8",
            ),
        ] {
            rejects(&info, &options, email, reason);
            let error = builder
                .build_envelope(&envelope(), email, &options, false)
                .unwrap_err();
            assert!(error.is_invalid_input(), "{error}");
        }

        let binary =
            SendOptions::new().mail_parameter(MailParameter::Body(MailBodyParameter::BinaryMime));
        rejects(
            &info,
            &binary,
            b"Subject: caf\xe9\r\n\r\n\0",
            "invalid UTF-8",
        );
        builder
            .build_envelope(
                &envelope(),
                b"Subject: caf\xc3\xa9\r\n\r\n\0\n\r",
                &binary,
                true,
            )
            .unwrap();
        // An 8bit body may use a legacy charset even though exposed headers
        // must be UTF-8.
        builder
            .build_envelope(
                &envelope(),
                b"Content-Transfer-Encoding: 8bit\r\n\r\ncaf\xe9",
                &options,
                false,
            )
            .unwrap();
    }

    #[test]
    fn explicit_size_requires_advertisement_on_every_send_path() {
        rejects(
            &server("250 smtp.example\r\n"),
            &SendOptions::new().mail_parameter(MailParameter::Size(4)),
            b"body",
            "SIZE requires server SIZE support",
        );
    }

    #[test]
    fn generic_mail_parameters_cannot_spell_typed_keywords() {
        let info = server("250 smtp.example\r\n");
        for keyword in [
            "BODY",
            "SIZE",
            "SMTPUTF8",
            "REQUIRETLS",
            "HOLDFOR",
            "HOLDUNTIL",
            "BY",
            "MT-PRIORITY",
            "RET",
            "ENVID",
        ] {
            rejects(
                &info,
                &SendOptions::new().mail_parameter(MailParameter::Other {
                    keyword: keyword.to_ascii_lowercase(),
                    value: Some("1".to_owned()),
                }),
                b"body",
                "must use its typed variant",
            );
            rejects(
                &info,
                &SendOptions::new().mail_parameter(MailParameter::OtherRaw {
                    keyword: keyword.to_owned(),
                    value: Some("1".to_owned()),
                }),
                b"body",
                "must use its typed variant",
            );
        }
    }

    #[test]
    fn unknown_custom_mail_parameters_remain_available() {
        let info = server("250 smtp.example\r\n");
        let builder = EnvelopeBuilder {
            server_info: &info,
            encrypted: false,
        };
        let options = SendOptions::new()
            .mail_parameter(MailParameter::Other {
                keyword: "X-VENDOR".to_owned(),
                value: Some("a b".to_owned()),
            })
            .mail_parameter(MailParameter::OtherRaw {
                keyword: "X-RAW".to_owned(),
                value: Some("value!".to_owned()),
            });

        let (mail, _) = builder
            .build_envelope(&envelope(), b"body", &options, false)
            .unwrap();
        assert_eq!(
            mail.to_string(),
            "MAIL FROM:<sender@example.com> X-VENDOR=a+20b X-RAW=value!\r\n"
        );
    }

    #[test]
    fn duplicate_mail_keywords_are_rejected_for_typed_and_custom_parameters() {
        let info = server("250-smtp.example\r\n250-DSN\r\n250-8BITMIME\r\n250 SIZE 1000\r\n");
        let cases = [
            SendOptions::new()
                .dsn_return(DsnReturn::Full)
                .dsn_return(DsnReturn::Headers),
            SendOptions::new()
                .mail_parameter(MailParameter::Body(MailBodyParameter::SevenBit))
                .mail_parameter(MailParameter::Body(MailBodyParameter::EightBitMime)),
            SendOptions::new()
                .mail_parameter(MailParameter::Size(4))
                .mail_parameter(MailParameter::Size(5)),
            SendOptions::new()
                .mail_parameter(MailParameter::Other {
                    keyword: "X-TEST".to_owned(),
                    value: None,
                })
                .mail_parameter(MailParameter::OtherRaw {
                    keyword: "x-test".to_owned(),
                    value: None,
                }),
        ];
        for options in cases {
            rejects(&info, &options, b"body", "duplicate MAIL parameter keyword");
        }
    }

    #[test]
    fn advertised_size_is_emitted_once_and_still_enforces_limits() {
        for reply in [
            "250-smtp.example\r\n250 SIZE\r\n",
            "250-smtp.example\r\n250 SIZE 10\r\n",
        ] {
            let info = server(reply);
            let builder = EnvelopeBuilder {
                server_info: &info,
                encrypted: false,
            };
            for (options, size) in [
                (SendOptions::new(), 6),
                (SendOptions::new().mail_parameter(MailParameter::Size(4)), 4),
            ] {
                let (mail, _) = builder
                    .build_envelope(&envelope(), b"body", &options, false)
                    .unwrap();
                assert_eq!(
                    mail.to_string(),
                    format!("MAIL FROM:<sender@example.com> SIZE={size}\r\n")
                );
                let (mail, _) = builder
                    .build_envelope(&envelope(), b"body", &options, true)
                    .unwrap();
                assert_eq!(
                    mail.to_string(),
                    "MAIL FROM:<sender@example.com> SIZE=4\r\n"
                );
            }
        }
        let info = server("250-smtp.example\r\n250 SIZE 3\r\n");
        for options in [
            SendOptions::new(),
            SendOptions::new().mail_parameter(MailParameter::Size(1)),
        ] {
            rejects(&info, &options, b"body", "server-advertised SIZE limit");
        }
        rejects(
            &server("250-smtp.example\r\n250 SIZE 10\r\n"),
            &SendOptions::new().mail_parameter(MailParameter::Size(11)),
            b"body",
            "server-advertised SIZE limit",
        );
    }

    #[test]
    fn direct_and_batch_commands_share_inference_and_recipient_overrides() {
        let info =
            server("250-smtp.example\r\n250-DSN\r\n250-8BITMIME\r\n250-SMTPUTF8\r\n250 SIZE\r\n");
        let builder = EnvelopeBuilder {
            server_info: &info,
            encrypted: false,
        };
        let envelope = Envelope::new(
            Some(Address::new_dangerous("s\u{e9}nder", "example.com")),
            envelope().to().to_vec(),
        )
        .unwrap();
        let options = SendOptions::new()
            .notify([DsnNotify::Success])
            .unwrap()
            .recipient_never_notify(envelope.to()[0].clone());
        let body = b"\xc3\xa9";
        let (mail, rcpt) = builder
            .build_envelope(&envelope, body, &options, false)
            .unwrap();
        assert_eq!(
            mail.to_string(),
            "MAIL FROM:<s\u{e9}nder@example.com> SMTPUTF8 BODY=8BITMIME SIZE=4\r\n"
        );
        assert_eq!(
            rcpt[0].to_string(),
            "RCPT TO:<recipient@example.com> NOTIFY=NEVER\r\n"
        );
        for protocol in [Dialect::Smtp, Dialect::Lmtp] {
            let recipients = vec![SmtpBatchRecipient {
                id: BatchItemId("recipient".to_owned()),
                address: envelope.to()[0].clone(),
            }];
            let Ok(plan) = builder.build_batch(
                protocol,
                envelope.from().cloned(),
                recipients,
                body,
                &options,
            ) else {
                panic!("valid options must build");
            };
            assert_eq!(plan.mail, mail);
            assert_eq!(plan.recipients, rcpt);
            assert_eq!(plan.body, BodyKind::Data);
            assert_eq!(&*plan.payload, body);
        }
    }

    #[test]
    fn a_chunking_server_takes_the_batch_over_bdat_with_size_from_the_payload() {
        let info = server("250-smtp.example\r\n250-CHUNKING\r\n250 SIZE\r\n");
        let builder = EnvelopeBuilder {
            server_info: &info,
            encrypted: false,
        };
        let plan_for = |body: &'static [u8], options: &SendOptions| {
            let recipients = vec![SmtpBatchRecipient {
                id: BatchItemId("recipient".to_owned()),
                address: envelope().to()[0].clone(),
            }];
            builder
                .build_batch(
                    Dialect::Smtp,
                    envelope().from().cloned(),
                    recipients,
                    body,
                    options,
                )
                .map_err(|(error, _)| error)
        };
        // Text without a final CRLF gets the one DATA would have supplied,
        // and SIZE counts the bytes BDAT will write.
        let plan = plan_for(b"Subject: x\r\n\r\nbody", &SendOptions::new()).unwrap();
        assert_eq!(plan.body, BodyKind::Bdat);
        assert_eq!(&*plan.payload, b"Subject: x\r\n\r\nbody\r\n");
        assert_eq!(
            plan.mail.to_string(),
            "MAIL FROM:<sender@example.com> SIZE=20\r\n"
        );
        // An explicit BINARYMIME is byte-exact; it still needs the server
        // to advertise BINARYMIME, which this one does not.
        let error = plan_for(
            b"body",
            &SendOptions::new().mail_parameter(MailParameter::Body(MailBodyParameter::BinaryMime)),
        );
        assert!(error.is_err());
        let info = server("250-smtp.example\r\n250-CHUNKING\r\n250-BINARYMIME\r\n250 SIZE\r\n");
        let builder = EnvelopeBuilder {
            server_info: &info,
            encrypted: false,
        };
        let recipients = vec![SmtpBatchRecipient {
            id: BatchItemId("recipient".to_owned()),
            address: envelope().to()[0].clone(),
        }];
        let plan = builder
            .build_batch(
                Dialect::Smtp,
                envelope().from().cloned(),
                recipients,
                b"body",
                &SendOptions::new()
                    .mail_parameter(MailParameter::Body(MailBodyParameter::BinaryMime)),
            )
            .map_err(|(error, _)| error)
            .unwrap();
        assert_eq!(&*plan.payload, b"body");
        assert_eq!(
            plan.mail.to_string(),
            "MAIL FROM:<sender@example.com> SIZE=4 BODY=BINARYMIME\r\n"
        );
    }
}
