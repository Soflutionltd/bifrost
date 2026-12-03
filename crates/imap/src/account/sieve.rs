//! Account filter-lane adapter for the sibling ManageSieve protocol.

use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, Application, CompensationOutcome, Created,
    DiagnosticText, ErrorScope, FilterScript, FilterValidation, PartialCommitBuilder, PrimaryLeg,
    ScriptLanguage, ServerFilter, ServerFilterCreate, ServerFilterId, ServerFilterPatch,
    StepEffect, StepReplay, StepTargets, TargetRef, TargetRole, TransmissionState, Updated,
    Warning, WarningKind,
};

use super::error::ImapErrorContext;
use super::{ImapAccount, account_error_with};
use crate::Error;
pub use crate::sieve::ManageSieveConfig;
use crate::sieve::{Error as SieveError, ManageSieveClient, WriteOutcome, validation_error};

pub(crate) fn filters_list(
    account: ImapAccount,
) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
    Box::pin(async move {
        let mut client = open_client(&account, AccountOperation::FiltersList).await?;
        let scripts = client
            .list_scripts()
            .await
            .map_err(to_acct_err(AccountOperation::FiltersList))?;
        let mut filters = Vec::with_capacity(scripts.len());
        for script in scripts {
            let body = client
                .get_script(&script.name)
                .await
                .map_err(to_acct_err(AccountOperation::FiltersList))?;
            filters.push(ServerFilter::Script(FilterScript {
                id: ServerFilterId(script.name.clone()),
                name: Some(script.name),
                language: ScriptLanguage::Sieve,
                body,
                is_active: script.is_active,
            }));
        }
        Ok(filters)
    })
}

pub(crate) fn filter_create(
    account: ImapAccount,
    filter: ServerFilterCreate,
) -> AccountFuture<Result<Created<ServerFilterId>, AccountError>> {
    Box::pin(async move {
        let ServerFilterCreate::Script(script) = filter else {
            return Err(shape_unsupported(&account, AccountOperation::FilterCreate));
        };
        if !matches!(script.language, ScriptLanguage::Sieve) {
            return Err(invalid(
                AccountOperation::FilterCreate,
                "IMAP ManageSieve only supports Sieve scripts",
            ));
        }
        let name = script.name.ok_or_else(|| {
            invalid(
                AccountOperation::FilterCreate,
                "IMAP ManageSieve script creation requires a name",
            )
        })?;
        let staging = staging_name()?;
        let mut client = open_client(&account, AccountOperation::FilterCreate).await?;
        create_script(&mut client, name, &script.body, script.is_active, &staging).await
    })
}

/// A unique name to upload a new script under before renaming it into
/// place. It is an ordinary script name, visible to other clients while it
/// exists.
fn staging_name() -> Result<String, AccountError> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).map_err(|error| {
        to_acct_err(AccountOperation::FilterCreate)(SieveError::Internal(format!(
            "failed to generate a staging script name: {error}"
        )))
    })?;
    let suffix: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!("bifrost-staging-{suffix}"))
}

/// Create `name` without replacing a script that already has it.
///
/// PUTSCRIPT replaces by name (RFC 5804 2.6), and the caller-supplied name
/// is the filter id, so a plain PUTSCRIPT over an existing "main" would
/// silently overwrite the user's script and report `Created`. An Outlook
/// user creating a rule with a taken name expects a refusal instead.
///
/// On a server advertising `VERSION` the script is uploaded under a unique
/// staging name and moved into place with RENAMESCRIPT, which the server
/// refuses atomically when the name is taken. Limits: a staging script left
/// by a lost connection stays visible until deleted, and another client
/// could activate the staging script in the moment before the rename, so a
/// `Created` for an inactive create cannot certify the script was inactive
/// when installed. On an older server without RENAMESCRIPT the name is
/// checked with LISTSCRIPTS first and then written directly: best effort,
/// since a script created by another client between the two is overwritten.
async fn create_script(
    client: &mut ManageSieveClient,
    name: String,
    body: &str,
    is_active: bool,
    staging: &str,
) -> Result<Created<ServerFilterId>, AccountError> {
    const OP: AccountOperation = AccountOperation::FilterCreate;
    let advisories = if client.renames() {
        staged_put(client, &name, body, staging).await?
    } else {
        let scripts = client.list_scripts().await.map_err(to_acct_err(OP))?;
        if scripts.iter().any(|script| script.name == name) {
            return Err(name_taken());
        }
        match client.put_script(&name, body).await {
            WriteOutcome::Done { advisory } => advisory.into_iter().collect(),
            // One write of the caller's own body under the caller's name:
            // replaying it converges, so an unconfirmed put needs no record.
            outcome => return Err(failed_write(OP, outcome)),
        }
    };
    let activation = if is_active {
        Some(client.set_active(Some(&name)).await)
    } else {
        None
    };
    Ok(created_after_save(name, advisories, activation))
}

/// Upload under `staging`, then rename onto `name`. Returns the server's
/// advisories in wire order.
async fn staged_put(
    client: &mut ManageSieveClient,
    name: &str,
    body: &str,
    staging: &str,
) -> Result<Vec<String>, AccountError> {
    const OP: AccountOperation = AccountOperation::FilterCreate;
    let mut advisories = Vec::new();
    match client.put_script(staging, body).await {
        WriteOutcome::Done { advisory } => advisories.extend(advisory),
        WriteOutcome::Refused(error) => return Err(to_acct_err(OP)(error)),
        WriteOutcome::Unconfirmed(error) => {
            // The named filter was never written, so a replay cannot
            // duplicate it; at worst it leaves another staging script.
            let leaf = unconfirmed_err(OP)(error);
            let record = PartialCommitBuilder::new(PrimaryLeg::new(
                StepEffect::Created,
                script_targets(&[(TargetRole::Subject, staging)]),
                StepReplay::Repeatable,
                Application::from_leaf(&leaf),
            ));
            return Err(super::error::finish_partial(leaf, record));
        }
    }
    let (leaf, refused) = match client.rename_script(staging, name).await {
        WriteOutcome::Done { advisory } => {
            advisories.extend(advisory);
            return Ok(advisories);
        }
        WriteOutcome::Refused(error) => (to_acct_err(OP)(error), true),
        WriteOutcome::Unconfirmed(error) => (unconfirmed_err(OP)(error), false),
    };
    // The rename leg failed after the staging upload committed. A replay
    // after a rename that did land meets the name this create took.
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Created,
        script_targets(&[
            (TargetRole::Source, staging),
            (TargetRole::Destination, name),
        ]),
        StepReplay::Blocking,
        Application::from_leaf(&leaf),
    ));
    let staged = record.committed(
        StepEffect::Created,
        script_targets(&[(TargetRole::Subject, staging)]),
        StepReplay::Repeatable,
    );
    // Only a definite refusal leaves the staging script where it was. After
    // an unconfirmed rename it may already be the named filter, which must
    // never be deleted as compensation.
    if refused {
        let outcome = match client.delete_script(staging).await {
            Ok(()) => CompensationOutcome::Succeeded,
            Err(error) => {
                CompensationOutcome::from_error(to_acct_err(AccountOperation::FilterDelete)(error))
            }
        };
        record.compensation(
            StepEffect::Deleted,
            script_targets(&[(TargetRole::Subject, staging)]),
            vec![staged],
            outcome,
        );
    }
    Err(super::error::finish_partial(leaf, record))
}

/// The scripts a staged-create leg touched, by name. A ManageSieve script
/// name is its filter id, so each leg's identity is exactly known.
fn script_targets(scripts: &[(TargetRole, &str)]) -> StepTargets {
    StepTargets::complete(
        scripts
            .iter()
            .map(|(role, name)| {
                TargetRef::new(
                    *role,
                    ErrorScope::Filter {
                        id: ServerFilterId((*name).to_owned()),
                    },
                )
            })
            .collect(),
    )
}

/// The refusal for a create whose name is already taken: the same
/// classification as the server's own ALREADYEXISTS, with nothing sent.
fn name_taken() -> AccountError {
    super::error::sieve_account_error(
        SieveError::Sieve {
            code: Some(crate::sieve::SieveResponseCode::AlreadyExists),
            message: "a filter with this name already exists".into(),
        },
        ImapErrorContext::sieve(AccountOperation::FilterCreate)
            .with_transmission_state(TransmissionState::Unsent),
    )
}

/// The refusal for an update whose target was not listed: nothing was
/// written, so the update never recreates a script deleted elsewhere.
///
/// Built here, not as a fabricated server `NONEXISTENT`: no server answered
/// the update, the client read the listing's omission as absence, so the
/// evidence is `Local`. A real `NONEXISTENT` reply stays ordinary absence.
fn target_missing() -> AccountError {
    use bifrost_types::{
        AbsenceEvidence, AccountErrorBuilder, AttemptCause, Cause, PrimaryCause, Protocol,
        RequestCause, ResourceKind,
    };
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what: ResourceKind::Filter,
        id: None,
        evidence: AbsenceEvidence::Local,
    }))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .text(DiagnosticText::support_only(
        "no filter with this name exists",
    ))
    .context(bifrost_types::AccountErrorContext::new(
        None,
        Protocol::ManageSieve,
    ))
    .operation(AccountOperation::FilterUpdate)
    .try_build()
    .expect("valid account error classification")
}

/// A write that did not complete, as a plain error: a refusal changed
/// nothing; an unconfirmed write carries `InFlight` evidence.
fn failed_write(op: AccountOperation, outcome: WriteOutcome) -> AccountError {
    match outcome {
        WriteOutcome::Refused(error) => to_acct_err(op)(error),
        WriteOutcome::Unconfirmed(error) => unconfirmed_err(op)(error),
        WriteOutcome::Done { .. } => unreachable!("a completed write is not a failure"),
    }
}

/// The answer to a create whose script the server stored under its name.
///
/// From the save on the filter exists, so the answer is `Created` whatever
/// activation does: an Outlook user whose rule was saved expects "saved",
/// never a failure that invites saving it again. What did not go to plan
/// rides along as warnings, in the order it happened.
fn created_after_save(
    name: String,
    advisories: Vec<String>,
    activation: Option<WriteOutcome>,
) -> Created<ServerFilterId> {
    let mut warnings: Vec<Warning> = advisories.into_iter().map(advisory_warning).collect();
    warnings.extend(activation.and_then(|outcome| {
        activation_result(
            AccountOperation::FilterCreate,
            outcome,
            "The filter was saved, but the server refused to make it the active filter",
            "The filter was saved, but whether it is now the active filter could not be \
             confirmed",
        )
    }));
    warnings.into_iter().fold(
        Created::identified(ServerFilterId(name)),
        Created::with_warning,
    )
}

/// The warning, if any, an activation leg adds after the script was stored.
fn activation_result(
    op: AccountOperation,
    outcome: WriteOutcome,
    refused: &str,
    unconfirmed: &str,
) -> Option<Warning> {
    match outcome {
        WriteOutcome::Done { advisory } => advisory.map(advisory_warning),
        WriteOutcome::Refused(error) => Some(activation_warning(refused, to_acct_err(op)(error))),
        WriteOutcome::Unconfirmed(error) => {
            Some(activation_warning(unconfirmed, unconfirmed_err(op)(error)))
        }
    }
}

/// A server's `OK (WARNINGS)` on a save. The user saving a rule expects to
/// read the same warnings `filter_validate` would have shown, so the
/// server's text is user-safe: it is compiler output about the user's own
/// script, shown to that user.
fn advisory_warning(text: String) -> Warning {
    let warning = Warning::user_safe(
        WarningKind::ServerAdvisory,
        "The filter was saved, and the server reported warnings about it",
    );
    if text.trim().is_empty() {
        warning
    } else {
        warning.with_protocol_detail(DiagnosticText::user_safe(text))
    }
}

/// An activation that did not complete after the save did. No claim about
/// the resulting active state is made: a replaced script may have kept its
/// earlier status. The activation leg's error is attached; its recovery
/// advice concerns activation, never the save. Its attempt evidence is the
/// machine-readable difference between the two: `Acknowledged` for a refusal
/// (nothing changed), `InFlight` for an answer that never confirmed the
/// change (it may have happened).
fn activation_warning(message: &str, error: AccountError) -> Warning {
    Warning::user_safe(WarningKind::FilterActivationIncomplete, message).with_error(error)
}

pub(crate) fn filter_update(
    account: ImapAccount,
    filter: ServerFilterId,
    patch: ServerFilterPatch,
) -> AccountFuture<Result<Updated, AccountError>> {
    Box::pin(async move {
        let ServerFilterPatch::Script(patch) = patch else {
            return Err(shape_unsupported(&account, AccountOperation::FilterUpdate));
        };
        if patch.name.is_some() {
            return Err(invalid(
                AccountOperation::FilterUpdate,
                "IMAP ManageSieve script names are filter ids and cannot be patched",
            ));
        }
        if account.config.sieve.is_none() {
            return Err(super::error::unsupported(AccountOperation::FilterUpdate));
        }
        if patch.body.is_none() && patch.is_active.is_none() {
            return Ok(Updated::new());
        }
        let mut client = open_client(&account, AccountOperation::FilterUpdate).await?;
        update_script(
            &mut client,
            &filter.0,
            patch.body.as_deref(),
            patch.is_active,
        )
        .await
    })
}

/// Apply a script edit, then an activation change.
///
/// The target must be listed before anything is written: PUTSCRIPT creates
/// a missing name, and an update must not recreate a script deleted
/// elsewhere. That refuses a target observed absent; ManageSieve has no
/// conditional PUTSCRIPT, so a script deleted between the listing and the
/// write is still recreated.
///
/// Deactivation is `SETACTIVE ""`, which turns off whichever script is
/// active, not the one named. It is sent only when a listing taken
/// immediately before shows this script active, so an edit that marks an
/// already-inactive script inactive leaves another active script alone.
/// ManageSieve has no conditional SETACTIVE, so another client activating a
/// different script between that listing and the command is still turned
/// off.
///
/// Once the body is stored, the answer is `Ok` whatever activation does,
/// the same contract as create: an Outlook user who edited a rule expects
/// "saved" with a note that it could not be turned on or off, not a failure
/// that invites making the edit again. Without a body, the activation
/// change is the whole update and its failure is the error.
async fn update_script(
    client: &mut ManageSieveClient,
    name: &str,
    body: Option<&str>,
    is_active: Option<bool>,
) -> Result<Updated, AccountError> {
    const OP: AccountOperation = AccountOperation::FilterUpdate;
    let listed = client.list_scripts().await.map_err(to_acct_err(OP))?;
    let Some(target) = listed.iter().find(|script| script.name == name) else {
        return Err(target_missing());
    };
    let mut target_active = target.is_active;
    let mut updated = Updated::new();
    let mut stored = false;
    if let Some(body) = body {
        match client.put_script(name, body).await {
            WriteOutcome::Done { advisory } => {
                updated = advisory
                    .into_iter()
                    .map(advisory_warning)
                    .fold(updated, Updated::with_warning);
                stored = true;
            }
            // A replay stores the same body under the same name, which
            // converges, so a failed put needs no record.
            outcome => return Err(failed_write(OP, outcome)),
        }
    }
    let Some(is_active) = is_active else {
        return Ok(updated);
    };
    let outcome = if is_active {
        client.set_active(Some(name)).await
    } else {
        if stored {
            match client.list_scripts().await {
                Ok(scripts) => {
                    target_active = scripts
                        .iter()
                        .any(|script| script.name == name && script.is_active);
                }
                Err(error) => {
                    return Ok(updated.with_warning(activation_warning(
                        "The filter was saved, but it could not be checked before turning it \
                         off, so it was left as it was",
                        to_acct_err(OP)(error),
                    )));
                }
            }
        }
        if target_active {
            client.set_active(None).await
        } else {
            WriteOutcome::Done { advisory: None }
        }
    };
    if !stored && !matches!(outcome, WriteOutcome::Done { .. }) {
        return Err(failed_write(OP, outcome));
    }
    let warning = activation_result(
        OP,
        outcome,
        "The filter was saved, but the server refused to change whether it is active",
        "The filter was saved, but whether its active state changed could not be confirmed",
    );
    Ok(warning.into_iter().fold(updated, Updated::with_warning))
}

pub(crate) fn filter_delete(
    account: ImapAccount,
    filter: ServerFilterId,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let mut client = open_client(&account, AccountOperation::FilterDelete).await?;
        client
            .delete_script(&filter.0)
            .await
            .map_err(to_acct_err(AccountOperation::FilterDelete))
    })
}

pub(crate) fn filter_validate(
    account: ImapAccount,
    filter: ServerFilterCreate,
) -> AccountFuture<Result<FilterValidation, AccountError>> {
    Box::pin(async move {
        let ServerFilterCreate::Script(script) = filter else {
            return Ok(validation_error(
                "IMAP ManageSieve only validates literal script filters",
            ));
        };
        if !matches!(script.language, ScriptLanguage::Sieve) {
            return Ok(validation_error(
                "IMAP ManageSieve only validates Sieve scripts",
            ));
        }
        let mut client = open_client(&account, AccountOperation::FilterValidate).await?;
        client
            .check_script(&script.body)
            .await
            .map_err(to_acct_err(AccountOperation::FilterValidate))
    })
}

async fn open_client(
    account: &ImapAccount,
    op: AccountOperation,
) -> Result<ManageSieveClient, AccountError> {
    let config = account
        .config
        .sieve
        .clone()
        .ok_or_else(|| super::error::unsupported(op))?;
    ManageSieveClient::connect(
        &config,
        &account.config.credentials,
        &account.config.auth_policy,
        account.bandwidth_budget.clone(),
        account.pool.sieve_meter(),
    )
    .await
    .map_err(to_acct_err(op))
}

fn to_acct_err(op: AccountOperation) -> impl Fn(SieveError) -> AccountError {
    move |err| super::error::sieve_account_error(err, ImapErrorContext::sieve(op))
}

/// Translate the error of a write whose answer never confirmed it: the
/// command may have taken effect, so the evidence is `InFlight`.
fn unconfirmed_err(op: AccountOperation) -> impl Fn(SieveError) -> AccountError {
    move |err| {
        super::error::sieve_account_error(
            err,
            ImapErrorContext::sieve(op).with_transmission_state(TransmissionState::InFlight),
        )
    }
}

/// A filter shape ManageSieve cannot carry. Named on the ManageSieve leg when
/// one is configured; an account without one has no filter leg, so the
/// refusal stays the IMAP account's.
fn shape_unsupported(account: &ImapAccount, op: AccountOperation) -> AccountError {
    if account.config.sieve.is_some() {
        super::error::sieve_unsupported(op)
    } else {
        super::error::unsupported(op)
    }
}

/// Input the ManageSieve leg refuses before any request.
fn invalid(op: AccountOperation, detail: impl Into<String>) -> AccountError {
    let detail: String = detail.into();
    account_error_with(
        Error::LocalRefusal(crate::error::LocalRefusal::InvalidInput(detail.into())),
        ImapErrorContext::sieve(op),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sieve::SieveResponseCode;

    fn kinds(created: &Created<ServerFilterId>) -> Vec<WarningKind> {
        created
            .warnings()
            .iter()
            .map(|warning| warning.kind.clone())
            .collect()
    }

    #[test]
    fn a_saved_filter_is_created_whatever_activation_does() {
        let refused = SieveError::Sieve {
            code: Some(SieveResponseCode::TryLater),
            message: "busy".into(),
        };
        for (activation, expected) in [
            (None, vec![]),
            (Some(WriteOutcome::Done { advisory: None }), vec![]),
            (
                Some(WriteOutcome::Refused(refused)),
                vec![WarningKind::FilterActivationIncomplete],
            ),
            (
                Some(WriteOutcome::Unconfirmed(SieveError::Timeout)),
                vec![WarningKind::FilterActivationIncomplete],
            ),
        ] {
            let created = created_after_save("main".into(), vec![], activation);
            assert_eq!(created.id().map(|id| id.0.as_str()), Some("main"));
            assert_eq!(kinds(&created), expected);
            for warning in created.warnings() {
                let error = warning.error.as_ref().expect("activation error attached");
                assert_eq!(error.operation(), Some(AccountOperation::FilterCreate));
            }
        }
    }

    #[test]
    fn refused_and_unconfirmed_activation_say_different_things() {
        let message = |activation| {
            created_after_save("main".into(), vec![], Some(activation)).warnings()[0]
                .message
                .as_str()
                .to_owned()
        };
        let refused = message(WriteOutcome::Refused(SieveError::Sieve {
            code: None,
            message: "no".into(),
        }));
        let unconfirmed = message(WriteOutcome::Unconfirmed(SieveError::Timeout));
        assert!(refused.contains("refused"), "{refused}");
        assert!(
            unconfirmed.contains("could not be confirmed"),
            "{unconfirmed}"
        );
    }

    #[test]
    fn server_warnings_on_save_and_activation_reach_the_user_in_order() {
        let created = created_after_save(
            "main".into(),
            vec!["line 2: deprecated".into()],
            Some(WriteOutcome::Done {
                advisory: Some(String::new()),
            }),
        );
        assert_eq!(
            kinds(&created),
            vec![WarningKind::ServerAdvisory, WarningKind::ServerAdvisory]
        );
        let detail = created.warnings()[0]
            .protocol_detail
            .as_ref()
            .expect("server text kept");
        assert_eq!(detail.as_str(), "line 2: deprecated");
        assert_eq!(detail.visibility, bifrost_types::DetailVisibility::UserSafe);
        assert!(created.warnings()[1].protocol_detail.is_none());
    }

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A ManageSieve server that has already sent `replies`. With `hang_up`
    /// it then closes its side, so the next read finds a lost connection.
    async fn server(renames: bool, replies: &str, hang_up: bool) -> (ManageSieveClient, Server) {
        let (client, mut peer) = ManageSieveClient::in_memory(renames);
        peer.write_all(replies.as_bytes()).await.unwrap();
        if hang_up {
            peer.shutdown().await.unwrap();
        }
        (client, Server(peer))
    }

    struct Server(tokio::io::DuplexStream);

    impl Server {
        /// Every command the client sent, once the client is gone.
        async fn commands(mut self, client: ManageSieveClient) -> String {
            drop(client);
            let mut sent = Vec::new();
            self.0.read_to_end(&mut sent).await.unwrap();
            String::from_utf8(sent).unwrap()
        }
    }

    const STAGING: &str = "bifrost-staging-test";

    fn filter_ref(role: TargetRole, name: &str) -> TargetRef {
        TargetRef::new(
            role,
            ErrorScope::Filter {
                id: ServerFilterId(name.into()),
            },
        )
    }

    async fn create(
        renames: bool,
        replies: &str,
        hang_up: bool,
        is_active: bool,
    ) -> (Result<Created<ServerFilterId>, AccountError>, String) {
        let (mut client, server) = server(renames, replies, hang_up).await;
        let result = create_script(&mut client, "main".into(), "keep;", is_active, STAGING).await;
        (result, server.commands(client).await)
    }

    async fn update(
        replies: &str,
        hang_up: bool,
        body: Option<&str>,
        is_active: Option<bool>,
    ) -> (Result<Updated, AccountError>, String) {
        let (mut client, server) = server(true, replies, hang_up).await;
        let result = update_script(&mut client, "main", body, is_active).await;
        (result, server.commands(client).await)
    }

    #[tokio::test]
    async fn a_create_is_staged_and_renamed_into_place() {
        let (created, sent) = create(true, "OK\r\nOK\r\n", false, false).await;
        let created = created.expect("created");
        assert_eq!(created.id().map(|id| id.0.as_str()), Some("main"));
        assert!(created.warnings().is_empty());
        assert!(
            sent.starts_with(&format!("PUTSCRIPT \"{STAGING}\"")),
            "{sent}"
        );
        assert!(
            sent.contains(&format!("RENAMESCRIPT \"{STAGING}\" \"main\"\r\n")),
            "{sent}"
        );
    }

    #[tokio::test]
    async fn a_create_over_a_taken_name_is_refused_and_the_staging_script_removed() {
        let (error, sent) = create(
            true,
            "OK\r\nNO (ALREADYEXISTS) \"exists\"\r\nOK\r\n",
            false,
            false,
        )
        .await;
        let error = error.expect_err("taken name refused");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(
                bifrost_types::RequestErrorKind::PreconditionFailed
            )
        ));
        let record = error.partial_commit().expect("staging upload recorded");
        assert_eq!(record.primary().application, Application::NotApplied);
        assert_eq!(record.steps().len(), 1);
        assert!(matches!(
            record.compensations()[0].outcome(),
            CompensationOutcome::Succeeded
        ));
        assert_eq!(
            record.primary().targets,
            StepTargets::complete(vec![
                filter_ref(TargetRole::Source, STAGING),
                filter_ref(TargetRole::Destination, "main"),
            ])
        );
        let staging = StepTargets::complete(vec![filter_ref(TargetRole::Subject, STAGING)]);
        assert_eq!(record.steps()[0].targets(), &staging);
        assert_eq!(record.compensations()[0].targets(), &staging);
        assert!(
            sent.contains(&format!("DELETESCRIPT \"{STAGING}\"\r\n")),
            "{sent}"
        );
    }

    #[tokio::test]
    async fn an_unconfirmed_rename_is_uncertain_and_never_compensated() {
        let (error, sent) = create(true, "OK\r\n", true, false).await;
        let error = error.expect_err("unconfirmed rename");
        let record = error.partial_commit().expect("staging upload recorded");
        assert_eq!(record.primary().application, Application::Uncertain);
        assert!(record.compensations().is_empty());
        assert!(!sent.contains("DELETESCRIPT"), "{sent}");
    }

    #[tokio::test]
    async fn an_unconfirmed_staging_upload_is_uncertain_and_repeatable() {
        let (error, sent) = create(true, "", true, false).await;
        let error = error.expect_err("unconfirmed upload");
        let record = error.partial_commit().expect("staging upload recorded");
        assert_eq!(record.primary().application, Application::Uncertain);
        assert_eq!(record.primary().replay, StepReplay::Repeatable);
        assert_eq!(
            record.primary().targets,
            StepTargets::complete(vec![filter_ref(TargetRole::Subject, STAGING)])
        );
        assert!(!sent.contains("RENAMESCRIPT"), "{sent}");
    }

    #[tokio::test]
    async fn a_legacy_server_refuses_a_listed_name_before_writing() {
        let (error, sent) = create(false, "\"main\"\r\nOK\r\n", false, false).await;
        let error = error.expect_err("taken name refused");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(
                bifrost_types::RequestErrorKind::PreconditionFailed
            )
        ));
        assert_eq!(Application::from_leaf(&error), Application::NotApplied);
        assert_eq!(sent, "LISTSCRIPTS\r\n");
    }

    #[tokio::test]
    async fn a_legacy_server_writes_a_free_name_directly() {
        let (created, sent) = create(false, "\"other\"\r\nOK\r\nOK\r\n", false, false).await;
        assert!(created.expect("created").warnings().is_empty());
        assert!(sent.contains("PUTSCRIPT \"main\""), "{sent}");
        assert!(!sent.contains("RENAMESCRIPT"), "{sent}");
    }

    #[tokio::test]
    async fn an_update_never_recreates_a_missing_script() {
        let (error, sent) = update("\"other\"\r\nOK\r\n", false, Some("keep;"), None).await;
        let error = error.expect_err("missing target");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Filter)
        ));
        // The client read the listing's omission; no server refused the update.
        assert!(!error.permits_absence_inference(bifrost_types::ResourceKind::Filter));
        let attempt = error.chain().iter().find_map(|c| match c {
            bifrost_types::Cause::Attempt(a) => Some(a.transmission_state),
            _ => None,
        });
        assert_eq!(attempt, Some(TransmissionState::Unsent));
        assert!(
            !error
                .chain()
                .iter()
                .any(|c| matches!(c, bifrost_types::Cause::Wire(_))),
            "no fabricated server code: {error:?}"
        );
        assert_eq!(sent, "LISTSCRIPTS\r\n");
    }

    #[tokio::test]
    async fn deactivating_an_inactive_script_leaves_the_active_one_alone() {
        let listing = "\"main\"\r\n\"other\" ACTIVE\r\nOK\r\n";
        let replies = format!("{listing}OK (WARNINGS) \"line 1: deprecated\"\r\n{listing}");
        let (updated, sent) = update(&replies, false, Some("keep;"), Some(false)).await;
        let updated = updated.expect("updated");
        let kinds: Vec<_> = updated.warnings().iter().map(|w| w.kind.clone()).collect();
        assert_eq!(kinds, vec![WarningKind::ServerAdvisory]);
        assert!(!sent.contains("SETACTIVE"), "{sent}");
    }

    #[tokio::test]
    async fn deactivating_the_active_script_sends_setactive_empty() {
        let replies = "\"main\" ACTIVE\r\nOK\r\nOK\r\n";
        let (updated, sent) = update(replies, false, None, Some(false)).await;
        assert!(updated.expect("updated").warnings().is_empty());
        assert!(sent.ends_with("SETACTIVE \"\"\r\n"), "{sent}");
    }

    #[tokio::test]
    async fn a_stored_edit_is_updated_whatever_activation_does() {
        let listing = "\"main\"\r\nOK\r\n";
        let refused = format!("{listing}OK\r\nNO \"cannot\"\r\n");
        let (updated, _) = update(&refused, false, Some("keep;"), Some(true)).await;
        let updated = updated.expect("saved edit is Ok");
        let warning = &updated.warnings()[0];
        assert_eq!(warning.kind, WarningKind::FilterActivationIncomplete);
        let error = warning.error.as_ref().expect("activation error");
        assert_eq!(Application::from_leaf(error), Application::NotApplied);

        let lost = format!("{listing}OK\r\nBYE \"going away\"\r\n");
        let (updated, _) = update(&lost, false, Some("keep;"), Some(true)).await;
        let updated = updated.expect("saved edit is Ok");
        let error = updated.warnings()[0]
            .error
            .as_ref()
            .expect("activation error");
        assert_eq!(Application::from_leaf(error), Application::Uncertain);
    }

    #[tokio::test]
    async fn an_activation_only_update_that_fails_is_an_error() {
        let (error, _) = update(
            "\"main\"\r\nOK\r\nNO \"cannot\"\r\n",
            false,
            None,
            Some(true),
        )
        .await;
        error.expect_err("nothing stored, so the failure is the answer");
    }
}
