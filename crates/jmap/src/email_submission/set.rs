use super::{
    Address, EmailSubmissionCreate, EmailSubmissionPatch, EmailSubmissionSet, Envelope,
    SetArguments, UndoStatus,
};
use crate::core::creation::{CreationId, IdOrRef};
use crate::email::{EmailId, EmailPatch};
use crate::identity::IdentityId;
use std::collections::HashMap;

impl EmailSubmissionCreate {
    pub(crate) fn identity_id(&mut self, identity_id: impl Into<IdentityId>) -> &mut Self {
        self.identity_id = Some(identity_id.into());
        self
    }

    pub(crate) fn email_id(&mut self, email_id: impl Into<EmailId>) -> &mut Self {
        self.email_id = Some(IdOrRef::Id(email_id.into()));
        self
    }

    /// Reference an Email created by an earlier method in the same request
    /// (`Email/set` create or `Email/import`), as `"emailId": "#<id>"`.
    pub(crate) fn email_id_creation_ref(&mut self, create_id: impl Into<String>) -> &mut Self {
        self.email_id = Some(IdOrRef::Reference(CreationId::named(create_id).reference()));
        self
    }

    pub(crate) fn envelope<S, T, U>(&mut self, mail_from: S, rcpt_to: T) -> &mut Self
    where
        S: Into<Address>,
        T: IntoIterator<Item = U>,
        U: Into<Address>,
    {
        self.envelope = Some(Envelope::new(mail_from, rcpt_to));
        self
    }

    pub(crate) fn undo_status(&mut self, undo_status: UndoStatus) -> &mut Self {
        self.undo_status = Some(undo_status);
        self
    }
}

impl EmailSubmissionPatch {
    pub(crate) fn undo_status(&mut self, undo_status: UndoStatus) -> &mut Self {
        self.undo_status = Some(undo_status);
        self
    }
}

impl Envelope {
    pub(crate) fn new<S, T, U>(mail_from: S, rcpt_to: T) -> Envelope
    where
        S: Into<Address>,
        T: IntoIterator<Item = U>,
        U: Into<Address>,
    {
        Envelope {
            mail_from: mail_from.into(),
            rcpt_to: rcpt_to.into_iter().map(std::convert::Into::into).collect(),
        }
    }
}

impl Address {
    pub(crate) fn new(email: impl Into<String>) -> Address {
        Address {
            email: email.into(),
            parameters: None,
        }
    }

    pub(crate) fn with_parameter(
        mut self,
        parameter: impl Into<String>,
        value: Option<impl Into<String>>,
    ) -> Self {
        self.parameters
            .get_or_insert_with(HashMap::new)
            .insert(parameter.into(), value.map(std::convert::Into::into));
        self
    }

    /// The `mailFrom` of a replacement submission that moves an existing
    /// scheduled send to `hold_until`. Every parameter the server reported is
    /// kept as returned (NOTIFY, RET, SMTPUTF8 and kin are the user's delivery
    /// options), except the ones that belong to the old transaction: any
    /// HOLDFOR or HOLDUNTIL (RFC 4865 makes them mutually exclusive, so the old
    /// hold must go before the new one is set) and ENVID, which RFC 8621
    /// section 7 lets the server replace with the old submission's id, so
    /// echoing it would tie the new transaction's DSNs to the canceled one.
    /// SMTP parameter names are case-insensitive, so the match is too.
    pub(crate) fn rescheduled_mail_from(&self, hold_until: String) -> Self {
        let mut address = self.clone();
        if let Some(parameters) = address.parameters.as_mut() {
            parameters.retain(|name, _| {
                !["holdfor", "holduntil", "envid"]
                    .iter()
                    .any(|dropped| name.eq_ignore_ascii_case(dropped))
            });
        }
        address.with_parameter("holduntil", Some(hold_until))
    }
}

impl From<String> for Address {
    fn from(email: String) -> Self {
        Address {
            email,
            parameters: None,
        }
    }
}

impl From<&str> for Address {
    fn from(email: &str) -> Self {
        Address {
            email: email.to_string(),
            parameters: None,
        }
    }
}

impl SetArguments {
    /// Reference an EmailSubmission by create-id ("c0"); the `#` prefix
    /// is added automatically per RFC 8621.
    pub(crate) fn on_success_update_email(
        &mut self,
        create_id: impl Into<String>,
    ) -> &mut EmailPatch {
        self.on_success_update_email_(IdOrRef::Reference(CreationId::named(create_id).reference()))
    }

    pub(crate) fn on_success_update_email_id(
        &mut self,
        id: impl Into<super::EmailSubmissionId>,
    ) -> &mut EmailPatch {
        self.on_success_update_email_(IdOrRef::Id(id.into()))
    }

    fn on_success_update_email_(
        &mut self,
        id: IdOrRef<super::EmailSubmissionId>,
    ) -> &mut EmailPatch {
        self.on_success_update_email
            .get_or_insert_with(HashMap::new)
            .entry(id)
            .or_default()
    }

    /// Reference an EmailSubmission by create-id ("c0"); the `#` prefix
    /// is added automatically.
    pub(crate) fn on_success_destroy_email(&mut self, create_id: impl Into<String>) -> &mut Self {
        self.on_success_destroy_email
            .get_or_insert_with(Vec::new)
            .push(IdOrRef::Reference(CreationId::named(create_id).reference()));
        self
    }

    pub(crate) fn on_success_destroy_email_id(
        &mut self,
        id: impl Into<super::EmailSubmissionId>,
    ) -> &mut Self {
        self.on_success_destroy_email
            .get_or_insert_with(Vec::new)
            .push(IdOrRef::Id(id.into()));
        self
    }
}

impl EmailSubmissionSet {
    pub(crate) fn on_success_update_email(
        &mut self,
        create_id: impl Into<String>,
    ) -> &mut EmailPatch {
        self.arguments().on_success_update_email(create_id)
    }

    pub(crate) fn on_success_update_email_id(
        &mut self,
        id: impl Into<super::EmailSubmissionId>,
    ) -> &mut EmailPatch {
        self.arguments().on_success_update_email_id(id)
    }

    #[must_use]
    pub(crate) fn on_success_destroy_email(mut self, create_id: impl Into<String>) -> Self {
        self.arguments().on_success_destroy_email(create_id);
        self
    }

    #[must_use]
    pub(crate) fn on_success_destroy_email_id(
        mut self,
        id: impl Into<super::EmailSubmissionId>,
    ) -> Self {
        self.arguments().on_success_destroy_email_id(id);
        self
    }
}

#[cfg(test)]
mod repeated_patch_tests {
    use super::SetArguments;
    use serde_json::json;

    /// RFC 8620 s5.3: a property naming an object created earlier in the
    /// request is `"#<creation-id>"`, not a nested `#emailId` result reference.
    #[test]
    fn a_created_email_is_referenced_by_its_creation_id() {
        let mut set = super::EmailSubmissionSet::new();
        set.create_with_id("submit0").email_id_creation_ref("c0");
        let wire = serde_json::to_value(&set).unwrap();
        let create = &wire["create"]["submit0"];
        assert_eq!(create["emailId"], json!("#c0"));
        assert!(create.get("#emailId").is_none());
    }

    #[test]
    fn repeated_submission_references_accumulate_email_patches() {
        let mut args = SetArguments::default();
        args.on_success_update_email("c0").keyword(
            &crate::email::keyword::Keyword::parse("$draft").unwrap(),
            false,
        );
        args.on_success_update_email("c0").keyword(
            &crate::email::keyword::Keyword::parse("$seen").unwrap(),
            true,
        );
        args.on_success_update_email_id("sub-1").keyword(
            &crate::email::keyword::Keyword::parse("$draft").unwrap(),
            false,
        );
        args.on_success_update_email_id("sub-1").keyword(
            &crate::email::keyword::Keyword::parse("$seen").unwrap(),
            true,
        );
        assert_eq!(
            serde_json::to_value(args).unwrap(),
            json!({"onSuccessUpdateEmail": {
                "#c0": {"keywords/$draft": null, "keywords/$seen": true},
                "sub-1": {"keywords/$draft": null, "keywords/$seen": true}
            }})
        );
    }
}
