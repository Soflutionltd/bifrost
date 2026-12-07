#![allow(clippy::wildcard_imports)]
use super::*;

impl ImapConnection {
    // -----------------------------------------------------------------------
    // Mailbox operations
    // -----------------------------------------------------------------------

    /// LIST mailboxes (RFC 3501 Section 6.3.8).
    ///
    /// For LIST-EXTENDED selection or return options, use
    /// [`ImapConnection::list_extended`].
    pub async fn list(
        &self,
        reference: &(impl crate::types::MailboxInput + ?Sized),
        pattern: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<Vec<MailboxInfo>, Error> {
        let cmd = super::request::List {
            reference: reference.mailbox_name()?.into(),
            pattern: pattern.mailbox_name()?.into(),
        };
        // The ListConsumer handles NOTIFY marker classification via the
        // per-response notify_snapshot passed by the dispatcher. Mid-stream
        // NOTIFICATIONOVERFLOW (RFC 5465 Section5.8) is handled automatically:
        // apply_side_effects clears the notify flags, so subsequent
        // snapshots have list=false.
        self.execute_request(cmd, timeout).await
    }

    /// LIST mailboxes with RFC 5258 selection options, multiple patterns, and
    /// return options (RFC 5258 Section 3 / RFC 9051 Section 6.3.9).
    ///
    /// Examples:
    /// - `selection_options = &["SUBSCRIBED"]`
    /// - `return_options = &["CHILDREN"]`
    /// - `return_options = &["STATUS (MESSAGES UNSEEN)"]`
    ///
    /// On `IMAP4rev1`, the connection enforces capability gates for the
    /// requested options:
    /// - `LIST-EXTENDED` for RFC 5258 syntax such as selection options,
    ///   multiple patterns, and all return options, including extension forms
    ///   like `SPECIAL-USE` and `STATUS (...)`
    /// - `LIST-STATUS` for `STATUS (...)`
    /// - `SPECIAL-USE` for `SPECIAL-USE`
    pub async fn list_extended(
        &self,
        reference: &str,
        patterns: &[&str],
        selection_options: &[&str],
        return_options: &[&str],
        timeout: Duration,
    ) -> Result<Vec<MailboxInfo>, Error> {
        let names = patterns
            .iter()
            .map(|name| MailboxName::new(*name))
            .collect::<Result<Vec<_>, _>>()?;
        let names = names.iter().collect::<Vec<_>>();
        self.list_extended_names(
            reference,
            &names,
            selection_options,
            return_options,
            timeout,
        )
        .await
    }

    pub(crate) async fn list_extended_names(
        &self,
        reference: &(impl crate::types::MailboxInput + ?Sized),
        patterns: &[&MailboxName],
        selection_options: &[&str],
        return_options: &[&str],
        timeout: Duration,
    ) -> Result<Vec<MailboxInfo>, Error> {
        let names = patterns
            .iter()
            .map(crate::types::MailboxInput::mailbox_name)
            .collect::<Result<Vec<_>, _>>()?;

        if selection_options.is_empty() && return_options.is_empty() && patterns.len() == 1 {
            return self.list(reference, patterns[0], timeout).await;
        }

        let cmd = super::request::ListExtended {
            selection_options: selection_options
                .iter()
                .map(|option| (*option).into())
                .collect(),
            reference: reference.mailbox_name()?.into(),
            patterns: names.into_iter().map(Into::into).collect(),
            return_options: return_options
                .iter()
                .map(|option| (*option).into())
                .collect(),
        };

        self.execute_request(cmd, timeout).await
    }

    #[cfg(test)]
    /// LIST with STATUS return option (RFC 5819 Section 2).
    ///
    /// Returns mailbox information paired with STATUS data for each mailbox.
    /// `status_items` is the raw status items string, e.g. `"MESSAGES UNSEEN"`.
    /// The server returns interleaved LIST and STATUS untagged responses;
    /// this method correlates them by mailbox name.
    pub async fn list_status(
        &self,
        reference: &(impl crate::types::MailboxInput + ?Sized),
        pattern: &(impl crate::types::MailboxInput + ?Sized),
        status_items: &str,
        timeout: Duration,
    ) -> Result<Vec<crate::types::ListStatusEntry>, Error> {
        // RFC 5819 Section 2 extends the LIST command syntax from RFC 5258
        // Section 3, so IMAP4rev1 needs both LIST-STATUS and LIST-EXTENDED.
        // RFC 9051 Section 6.3.9 folds LIST-STATUS into the IMAP4rev2 base.

        let cmd = super::request::ListStatus {
            reference: reference.mailbox_name()?.into(),
            pattern: pattern.mailbox_name()?.into(),
            status_items: status_items.into(),
        };
        self.execute_request(cmd, timeout).await
    }

    /// SELECT a mailbox (RFC 3501 Section 6.3.1).
    ///
    /// For CONDSTORE or QRESYNC options, use [`select_with`](Self::select_with).
    pub async fn select(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<SelectedMailbox, Error> {
        self.select_with(mailbox, &SelectOptions::default(), timeout)
            .await
    }

    /// SELECT a mailbox with extension options (RFC 3501 Section 6.3.1,
    /// RFC 7162 Sections 3.1.8 and 3.2.5.2).
    ///
    /// Pass [`SelectOptions::default()`] for a plain SELECT, or use the
    /// convenience constructors:
    /// - [`SelectOptions::condstore()`] for `SELECT <mailbox> (CONDSTORE)`
    /// - [`SelectOptions::qresync(params)`] for `SELECT <mailbox> (QRESYNC ...)`
    pub async fn select_with(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        options: &SelectOptions,
        timeout: Duration,
    ) -> Result<SelectedMailbox, Error> {
        self.select_or_examine(mailbox, false, options, timeout)
            .await
    }

    /// EXAMINE a mailbox with extension options (RFC 3501 Section 6.3.2,
    /// RFC 7162 Sections 3.1.8 and 3.2.5.2).
    ///
    /// Read-only variant of [`select_with`](Self::select_with). Pass
    /// [`SelectOptions::default()`] for a plain EXAMINE, or use the
    /// convenience constructors:
    /// - [`SelectOptions::condstore()`] for `EXAMINE <mailbox> (CONDSTORE)`
    /// - [`SelectOptions::qresync(params)`] for `EXAMINE <mailbox> (QRESYNC ...)`
    pub async fn examine_with(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        options: &SelectOptions,
        timeout: Duration,
    ) -> Result<SelectedMailbox, Error> {
        self.select_or_examine(mailbox, true, options, timeout)
            .await
    }

    /// Shared implementation for SELECT and EXAMINE commands
    /// (RFC 3501 Sections 6.3.1-6.3.2, RFC 7162 Sections 3.1.8 and 3.2.5.2).
    ///
    /// Handles common validation (UTF8=ONLY enforcement, session state),
    /// extension-specific capability checks (CONDSTORE, QRESYNC), command
    /// construction, and dispatch via [`SelectConsumer`].
    ///
    /// State transitions are handled by the driver task via the tagged SELECT
    /// effect in `ProtocolState::apply_tagged`:
    /// - Tagged OK -> `Selected` (RFC 3501 Section6.3.1)
    /// - Tagged NO -> `Authenticated` (deselects, RFC 3501 Section6.3.1)
    /// - Tagged BAD -> no change (RFC 3501 Section6)
    pub(super) async fn select_or_examine(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        is_examine: bool,
        options: &SelectOptions,
        timeout: Duration,
    ) -> Result<SelectedMailbox, Error> {
        let request = super::request::Selection {
            mailbox: mailbox.mailbox_name()?,
            is_examine,
            options: options.clone(),
            deselect_probe: false,
        };
        // NO/BAD and validation failures arrive as the ordinary `Err` of this
        // call now that `Finalized::output` carries them. The consumer still
        // reclassifies its accumulated responses as events on those paths -
        // that is the point of the envelope - but the caller no longer has to
        // unwrap a second, inner `Result` to see the failure.
        //
        // State transitions (Selected on OK, Authenticated on NO) are
        // handled by the driver's apply_tagged via the tagged SELECT effect.
        self.execute_request(request, timeout).await
    }

    /// Validate QRESYNC parameters before SELECT/EXAMINE (RFC 7162 Section 3.2.5.2).
    ///
    /// Checks live ENABLE state. Request construction owns operand validity.
    #[cfg(test)]
    pub(super) fn validate_qresync_params(&self, params: &QresyncParams) -> Result<(), Error> {
        super::admission::SessionView {
            snapshot: &self.state_rx.borrow(),
            tls_active: self.is_encrypted(),
        }
        .validate_qresync_params(params)
    }

    /// CREATE a mailbox (RFC 3501 Section 6.3.3).
    #[cfg(test)]
    pub async fn create(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<(), Error> {
        self.create_result(mailbox, timeout).await.map(|_| ())
    }

    /// CREATE a mailbox and return the server-assigned `MAILBOXID` when present
    /// (RFC 8474 Section 4.1).
    ///
    /// RFC 8474 Section 4.1: a server advertising `OBJECTID` MUST include a
    /// tagged `MAILBOXID` response code on successful CREATE. Servers without
    /// `OBJECTID` support, or non-conformant servers, may omit it, so this
    /// method returns `Ok(None)` in that case.
    pub(crate) async fn create_result(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<super::dispatch::CreateResult, Error> {
        let cmd = super::request::Create {
            mailbox: mailbox.mailbox_name()?,
        };
        self.execute_request(cmd, timeout).await
    }

    #[cfg(test)]
    /// CREATE a mailbox with special-use attributes (RFC 6154 Section 3).
    ///
    /// RFC 6154 Section 3 / Section 6 ABNF:
    /// `create-param =/ "USE" SP "(" [use-attr *(SP use-attr)] ")"`
    /// where `use-attr = "\All" / "\Archive" / "\Drafts" / "\Flagged" /
    ///                    "\Junk" / "\Sent" / "\Trash" / use-attr-ext`
    ///
    /// Requires the server to advertise `CREATE-SPECIAL-USE` capability.
    /// RFC 6154 Section 3: "Clients MUST NOT use the USE parameter unless the
    /// server advertises the CREATE-SPECIAL-USE capability."
    pub async fn create_special_use(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        special_use: &[MailboxAttribute],
        timeout: Duration,
    ) -> Result<(), Error> {
        self.create_special_use_with_mailbox_id(mailbox, special_use, timeout)
            .await
            .map(|_| ())
    }

    #[cfg(test)]
    /// CREATE a mailbox with special-use attributes and return the server's
    /// `MAILBOXID` when present (RFC 6154 Section 3, RFC 8474 Section 4.1).
    pub async fn create_special_use_with_mailbox_id(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        special_use: &[MailboxAttribute],
        timeout: Duration,
    ) -> Result<Option<String>, Error> {
        // RFC 6154 Section 3: CREATE is a `command-auth`  -  valid only in
        // Authenticated or Selected state.

        // RFC 6154 Section 3: "The USE parameter MUST NOT contain any
        // non-use-attr values." Reject base LIST attributes like \Noselect,
        // \HasChildren, etc. before sending the command.
        if let Some(bad) = special_use.iter().find(|a| !a.is_special_use()) {
            return Err(Error::LocalRefusal(
                crate::error::LocalRefusal::InvalidInput(
                    format!(
                        "CREATE USE parameter contains non-special-use attribute {} \
                 (RFC 6154 Section 3: USE MUST only contain use-attr values)",
                        bad.as_imap_str()
                    )
                    .into(),
                ),
            ));
        }
        let cmd = super::request::CreateSpecialUse {
            mailbox: mailbox.mailbox_name()?,
            special_use: special_use.to_vec(),
        };
        Ok(self.execute_request(cmd, timeout).await?.mailbox_id)
    }

    /// DELETE a mailbox (RFC 3501 Section 6.3.4).
    pub async fn delete(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<(), Error> {
        let cmd = super::request::Delete {
            mailbox: mailbox.mailbox_name()?,
        };
        self.execute_request(cmd, timeout).await
    }

    /// RENAME a mailbox (RFC 3501 Section 6.3.5).
    pub async fn rename(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        new_name: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<(), Error> {
        let cmd = super::request::Rename {
            mailbox: mailbox.mailbox_name()?,
            new_name: new_name.mailbox_name()?,
        };
        self.execute_request(cmd, timeout).await
    }

    #[cfg(test)]
    /// SUBSCRIBE to a mailbox (RFC 3501 Section 6.3.6).
    ///
    /// Adds the mailbox to the server's set of "active" or "subscribed" mailboxes
    /// returned by LSUB.
    pub async fn subscribe(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<(), Error> {
        let cmd = super::request::Subscribe {
            mailbox: mailbox.mailbox_name()?,
        };
        self.execute_request(cmd, timeout).await
    }

    #[cfg(test)]
    /// LSUB  -  list subscribed mailboxes (RFC 3501 Section 6.3.9).
    ///
    /// Obsoleted by LIST-EXTENDED (RFC 5258) but still required for servers
    /// that don't support `\Subscribed` attribute in LIST.
    pub async fn lsub(
        &self,
        reference: &(impl crate::types::MailboxInput + ?Sized),
        pattern: &(impl crate::types::MailboxInput + ?Sized),
        timeout: Duration,
    ) -> Result<Vec<MailboxInfo>, Error> {
        // RFC 9051 Appendix F item 19: LSUB was deprecated in IMAP4rev2.
        // Use LIST with \Subscribed return option instead.

        let cmd = super::request::Lsub {
            reference: reference.mailbox_name()?.into(),
            pattern: pattern.mailbox_name()?.into(),
        };
        self.execute_request(cmd, timeout).await
    }

    #[cfg(test)]
    /// CLOSE the selected mailbox (RFC 3501 Section 6.4.2).
    ///
    /// Permanently removes all messages with the `\Deleted` flag and returns
    /// to the authenticated state. Use [`unselect`](Self::unselect) to deselect
    /// without expunging.
    ///
    /// State transition to `Authenticated` is handled by the driver task
    /// via the tagged CLOSE effect in `ProtocolState::apply_tagged`.
    pub async fn close(&self, timeout: Duration) -> Result<(), Error> {
        self.execute_request(super::request::Close {}, timeout)
            .await?;
        Ok(())
    }

    /// UNSELECT  -  deselect the current mailbox without expunging
    /// (RFC 3691 Section 3).
    ///
    /// Closes the currently selected mailbox and returns to the
    /// Authenticated state, but unlike [`close`](Self::close) does NOT
    /// permanently remove messages with the `\Deleted` flag.
    ///
    /// Requires the `UNSELECT` capability or an `IMAP4rev2` connection
    /// (RFC 9051 folds UNSELECT into the base protocol).
    ///
    /// State transition to `Authenticated` is handled by the driver task
    /// via the tagged CLOSE effect in `ProtocolState::apply_tagged`.
    ///
    /// # Snapshot timing
    ///
    /// The state snapshot transitions to `Authenticated` only after the
    /// tagged OK is received and processed by the driver.
    pub async fn unselect(&self, timeout: Duration) -> Result<(), Error> {
        self.execute_request(super::request::Unselect {}, timeout)
            .await?;
        Ok(())
    }

    /// Leave the current mailbox before a SELECT or EXAMINE of `target` would
    /// switch to it undelimited.
    ///
    /// A switch on a server that does not promise `[CLOSED]` reads responses
    /// that may belong to either mailbox, so the driver publishes them as
    /// nobody's: a flag change another client made in the previous mailbox
    /// and announced in that window would reach no pass of it. An enterprise
    /// Outlook user expects that change to show, so the session leaves the
    /// previous mailbox first, while everything it reads is still that
    /// mailbox's: UNSELECT where it is available, else CLOSE when the
    /// selection was opened by EXAMINE (which removes nothing there), else
    /// (a read-write selection on a server without UNSELECT, or a refused
    /// UNSELECT) an EXAMINE of a freshly random mailbox name. RFC 3501
    /// section 6.3.1: a failed SELECT or EXAMINE leaves no mailbox selected,
    /// and section 6.4.2: their implicit close expunges nothing. RFC 3691
    /// names this as the historical way to deselect without expunging. The
    /// name is 128 random bits, so it cannot name an existing folder: a
    /// tagged NO proves nothing opened and the driver releases what the
    /// command read to the previous mailbox. An unexpected OK (some server
    /// resolved the name) is an ordinary ambiguous switch, quarantined as
    /// any is, and is closed again (EXAMINE: CLOSE removes nothing) when its
    /// answer validated. What remains ambiguous: a BAD, or a refused CLOSE
    /// after such an OK; the previous mailbox's announced changes then reach
    /// no pass, and a Basic folder's flags can stay stale until
    /// re-inventory. A reopen of the same mailbox is attributed by folder
    /// already and is left alone.
    ///
    /// For a holder with the session to itself: the decisions read the
    /// driver's published state, which only this holder's commands move.
    /// An error is returned only when the session is no longer usable.
    pub(crate) async fn deselect_before_switch(
        &self,
        target: &crate::types::MailboxName,
        timeout: Duration,
    ) -> Result<(), Error> {
        let snapshot = self.state_rx.borrow().clone();
        if snapshot.session_state != SessionState::Selected
            || snapshot.selected.as_ref() == Some(target)
            || snapshot.session.promises_closed()
        {
            return Ok(());
        }
        match self.unselect(timeout).await {
            Ok(()) => return Ok(()),
            Err(error) if !self.is_reusable() => return Err(error),
            Err(_) => {}
        }
        // Re-read: the refused attempt may itself have moved the session.
        let snapshot = self.state_rx.borrow().clone();
        if snapshot.session_state != SessionState::Selected {
            return Ok(());
        }
        if snapshot.selected_by_examine.is_none()
            || snapshot.selected_by_examine != snapshot.selected
        {
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes).expect("operating system randomness");
            let name = format!("bifrost-deselect-{:032x}", u128::from_le_bytes(bytes));
            let probe = super::request::Selection {
                mailbox: crate::types::MailboxName::new(name)?,
                is_examine: true,
                options: SelectOptions::default(),
                deselect_probe: true,
            };
            match self.execute_request(probe, timeout).await {
                // Opened after all: leave it again below if it validated.
                Ok(_) => {}
                Err(error) if !self.is_reusable() => return Err(error),
                Err(_) => return Ok(()),
            }
            let snapshot = self.state_rx.borrow().clone();
            if snapshot.session_state != SessionState::Selected
                || snapshot.selected_by_examine.is_none()
                || snapshot.selected_by_examine != snapshot.selected
            {
                return Ok(());
            }
        }
        match self
            .execute_request(super::request::Close {}, timeout)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if !self.is_reusable() => Err(error),
            Err(_) => Ok(()),
        }
    }

    /// STATUS of a mailbox without selecting it (RFC 3501 Section 6.3.10).
    ///
    /// `items` may be either a raw status item list such as
    /// `"MESSAGES UNSEEN UIDNEXT"` or an already parenthesized
    /// `"(MESSAGES UNSEEN UIDNEXT)"` list.
    ///
    /// Returns a [`StatusResult`] that includes any ambiguous same-mailbox
    /// `STATUS` responses when NOTIFY is active  -  see its documentation for
    /// details on the inherent protocol ambiguity (RFC 5465 Section 4).
    pub async fn status(
        &self,
        mailbox: &(impl crate::types::MailboxInput + ?Sized),
        items: &str,
        timeout: Duration,
    ) -> Result<StatusResult, Error> {
        let cmd = super::request::Status {
            mailbox: mailbox.mailbox_name()?,
            items: items.into(),
        };
        self.execute_request(cmd, timeout).await
    }
}

#[cfg(test)]
#[path = "mailbox_tests.rs"]
mod tests;
