use super::{Header, HeaderName, HeaderValue};
use crate::{
    BoxError,
    message::mailbox::{Mailbox, Mailboxes},
};

/// Header which can contains multiple mailboxes
pub trait MailboxesHeader {
    fn join_mailboxes(&mut self, other: Self);
}

macro_rules! mailbox_header {
    ($(#[$doc:meta])*($type_name: ident, $header_name: expr)) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $type_name(Mailbox, Option<String>);

        impl Header for $type_name {
            fn name() -> HeaderName {
                HeaderName::new_from_ascii_str($header_name)
            }

            fn parse(s: &str) -> Result<Self, BoxError> {
                let mailboxes = Mailboxes::parse_header(s)?;
                let spelling = mailboxes.header_spelling().map(str::to_owned);
                let mut mailboxes = mailboxes.into_iter();
                match (mailboxes.next(), mailboxes.next()) {
                    (Some(mailbox), None) => Ok(Self(mailbox, spelling)),
                    _ => Err(crate::address::AddressError::InvalidInput.into()),
                }
            }

            fn display(&self) -> HeaderValue {
                match &self.1 {
                    Some(raw) => HeaderValue::new(Self::name(), raw.clone()),
                    None => HeaderValue::mailboxes(Self::name(), &Mailboxes::from(self.0.clone())),
                }
            }
        }

        impl std::convert::From<Mailbox> for $type_name {
            #[inline]
            fn from(mailbox: Mailbox) -> Self {
                Self(mailbox, None)
            }
        }

        impl std::convert::From<$type_name> for Mailbox {
            #[inline]
            fn from(this: $type_name) -> Mailbox {
                this.0
            }
        }
    };
}

macro_rules! mailboxes_header {
    ($(#[$doc:meta])*($type_name: ident, $header_name: expr)) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $type_name(pub(crate) Mailboxes);

        impl MailboxesHeader for $type_name {
            fn join_mailboxes(&mut self, other: Self) {
                self.0.append_header(other.0);
            }
        }

        impl Header for $type_name {
            fn name() -> HeaderName {
                HeaderName::new_from_ascii_str($header_name)
            }

            fn parse(s: &str) -> Result<Self, BoxError> {
                let mailbox = Mailboxes::parse_header(s)?;
                Ok(Self(mailbox))
            }

            fn display(&self) -> HeaderValue {
                match self.0.header_spelling() {
                    Some(raw) => HeaderValue::new(Self::name(), raw.to_owned()),
                    None => HeaderValue::mailboxes(Self::name(), &self.0),
                }
            }
        }

        impl std::convert::From<Mailboxes> for $type_name {
            #[inline]
            fn from(mailboxes: Mailboxes) -> Self {
                Self(mailboxes)
            }
        }

        impl std::convert::From<$type_name> for Mailboxes {
            #[inline]
            fn from(this: $type_name) -> Mailboxes {
                this.0
            }
        }
    };
}

mailbox_header! {
    /**

    `Sender` header

    This header contains [`Mailbox`] associated with sender.

    ```no_test
    header::Sender("Mr. Sender <sender@example.com>".parse().unwrap())
    ```
     */
    (Sender, "Sender")
}

mailboxes_header! {
    /**

    `From` header

    This header contains [`Mailboxes`].

     */
    (From, "From")
}

mailboxes_header! {
    /**

    `Reply-To` header

    This header contains [`Mailboxes`].

     */
    (ReplyTo, "Reply-To")
}

mailboxes_header! {
    /**

    `To` header

    This header contains [`Mailboxes`].

     */
    (To, "To")
}

mailboxes_header! {
    /**

    `Cc` header

    This header contains [`Mailboxes`].

     */
    (Cc, "Cc")
}

mailboxes_header! {
    /**

    `Bcc` header

    This header contains [`Mailboxes`].

     */
    (Bcc, "Bcc")
}

#[cfg(test)]
mod test {

    use super::{From, Mailbox, Mailboxes, ReplyTo};
    use crate::message::header::{HeaderName, HeaderValue, Headers};

    #[test]
    fn format_single_without_name() {
        let from = Mailboxes::new().with("kayo@example.com".parse().unwrap());

        let mut headers = Headers::new();
        headers.set_known(From(from));

        assert_eq!(headers.to_string(), "From: kayo@example.com\r\n");
    }

    #[test]
    fn format_single_with_name() {
        let from = Mailboxes::new().with("Kayo <kayo@example.com>".parse().unwrap());

        let mut headers = Headers::new();
        headers.set_known(From(from));

        assert_eq!(headers.to_string(), "From: Kayo <kayo@example.com>\r\n");
    }

    #[test]
    fn format_single_with_phrase_name() {
        let from = Mailboxes::new().with("John Smith <john@example.com>".parse().unwrap());

        let mut headers = Headers::new();
        headers.set_known(From(from));

        assert_eq!(
            headers.to_string(),
            "From: John Smith <john@example.com>\r\n"
        );
    }

    #[test]
    fn format_single_with_digit_name() {
        let from = Mailboxes::new().with("User9 <user9@example.com>".parse().unwrap());

        let mut headers = Headers::new();
        headers.set_known(From(from));

        assert_eq!(headers.to_string(), "From: User9 <user9@example.com>\r\n");
    }

    #[test]
    fn format_reply_to_with_phrase_name() {
        let reply_to = Mailboxes::new().with("John Smith <john@example.com>".parse().unwrap());

        let mut headers = Headers::new();
        headers.set_known(ReplyTo(reply_to));

        assert_eq!(
            headers.to_string(),
            "Reply-To: John Smith <john@example.com>\r\n"
        );
    }

    #[test]
    fn format_multi_without_name() {
        let from = Mailboxes::new()
            .with("kayo@example.com".parse().unwrap())
            .with("pony@domain.tld".parse().unwrap());

        let mut headers = Headers::new();
        headers.set_known(From(from));

        assert_eq!(
            headers.to_string(),
            "From: kayo@example.com, pony@domain.tld\r\n"
        );
    }

    #[test]
    fn format_multi_with_name() {
        let from = vec![
            "Kayo <kayo@example.com>".parse().unwrap(),
            "Pony P. <pony@domain.tld>".parse().unwrap(),
        ];

        let mut headers = Headers::new();
        headers.set_known(From(from.into()));

        assert_eq!(
            headers.to_string(),
            "From: Kayo <kayo@example.com>, \"Pony P.\" <pony@domain.tld>\r\n"
        );
    }

    #[test]
    fn format_single_with_utf8_name() {
        let from = vec!["Кайо <kayo@example.com>".parse().unwrap()];

        let mut headers = Headers::new();
        headers.set_known(From(from.into()));

        assert_eq!(
            headers.to_string(),
            "From: =?UTF-8?B?0JrQsNC50L4=?= <kayo@example.com>\r\n"
        );
    }

    #[test]
    fn parse_single_without_name() {
        let from = vec!["kayo@example.com".parse().unwrap()].into();

        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "kayo@example.com".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), Some(From(from)));
    }

    #[test]
    fn parse_single_with_name() {
        let from = vec!["K. <kayo@example.com>".parse().unwrap()].into();

        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "K. <kayo@example.com>".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), Some(From(from)));
    }

    #[test]
    fn parse_multi_without_name() {
        let from: Vec<Mailbox> = vec![
            "kayo@example.com".parse().unwrap(),
            "pony@domain.tld".parse().unwrap(),
        ];

        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "kayo@example.com, pony@domain.tld".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), Some(From(from.into())));
    }

    #[test]
    fn parse_multi_with_name() {
        let from: Vec<Mailbox> = vec![
            "K. <kayo@example.com>".parse().unwrap(),
            "Pony P. <pony@domain.tld>".parse().unwrap(),
        ];

        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "K. <kayo@example.com>, Pony P. <pony@domain.tld>".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), Some(From(from.into())));
    }

    #[test]
    fn parse_multi_with_name_containing_comma() {
        let from: Vec<Mailbox> = vec![
            "\"Test, test\" <1@example.com>".parse().unwrap(),
            "\"Test2, test2\" <2@example.com>".parse().unwrap(),
        ];

        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "\"Test, test\" <1@example.com>, \"Test2, test2\" <2@example.com>".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), Some(From(from.into())));
    }

    #[test]
    fn parse_multi_with_name_containing_double_quotes() {
        let from: Vec<Mailbox> = vec![
            "\"Test, test\" <1@example.com>".parse().unwrap(),
            "\"Test2, \"test2\"\" <2@example.com>".parse().unwrap(),
        ];

        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "\"Test, test\" <1@example.com>, \"Test2, \"test2\"\" <2@example.com>".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), Some(From(from.into())));
    }

    #[test]
    fn parse_multi_with_name_containing_comma_last_broken() {
        let mut headers = Headers::new();
        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("From"),
            "\"Test, test\" <1@example.com>, \"Test2, test2\"".to_owned(),
        ));

        assert_eq!(headers.get::<From>(), None);
    }

    #[test]
    fn mailbox_format_address_with_angle_bracket() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(Some("<3".into()), "i@love.example".parse().unwrap())
            ),
            r#""<3" <i@love.example>"#
        );
    }
}
