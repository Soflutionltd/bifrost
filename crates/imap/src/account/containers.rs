//! Mailbox container projection and hierarchy edits.

use super::error::{folder_err, op_err, pim_malformed};
use super::folder_registry::folder_role;
use super::{ImapAccount, factory};
use crate::connection::ImapConnection;
use crate::types::{MailboxName, MailboxRights, StatusItem};
use bifrost_types::container::{
    Container, ContainerId, ContainerKind, ContainerList, ContainerNamespace, ContainerRights,
    Provenance,
};
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, Cause, ProtocolKind, TransmissionState,
};

pub(crate) fn containers_list(
    account: ImapAccount,
) -> AccountFuture<Result<ContainerList, AccountError>> {
    Box::pin(async move {
        reconcile_if_stale(&account, AccountOperation::ContainersList).await?;
        Ok(ContainerList {
            containers: containers_snapshot(&account),
            skipped_scopes: account.discovery_skips.clone(),
        })
    })
}

/// One hierarchy write, owned so it can run on an account-owned task.
enum HierarchyWrite {
    Create(MailboxName),
    Rename { from: MailboxName, to: MailboxName },
    Delete(MailboxName),
}

/// Run a hierarchy write and the personal re-LIST that must follow it on a
/// task the account owns, the caller awaiting its outcome.
///
/// The tagged OK is the user's result: the folder was created, renamed or
/// deleted, so the door returns success even when the re-LIST after it
/// fails. Reporting that as a failure, as this door once did, told an
/// enterprise user the edit had not happened and invited a retry that hits
/// ALREADYEXISTS or a missing source name. A failed re-LIST is logged and
/// marks the registry stale; `reconcile_if_stale` re-LISTs before the next
/// folder listing or hierarchy edit, so the list catches up at the next
/// look without the edit being repeated. A tagged OK alone does not tell us
/// the new tree (an INBOX rename leaves INBOX, DELETE can leave a
/// `\Noselect` parent, CREATE can make ancestors), so the registry is never
/// patched from the request; only a LIST is published.
///
/// The task boundary is the point of no return. Checkout, `deselect_target`
/// and the DELETE emptiness check run in the caller's future, so a caller
/// that leaves during them withdraws the edit. From the handoff onward the
/// write and its refresh-or-mark run to completion: a caller dropping after
/// the command reached the wire must not lose the invalidation, and the
/// connection would be retired as abandoned anyway. The handoff precedes
/// driver admission only by the spawn itself.
///
/// A failed write is returned as before. One whose outcome is unknown
/// (in flight when it failed) may have committed, so it also marks the
/// registry stale; this is a best-effort refresh trigger only, since a LIST
/// on another connection can still run before a late commit lands, and the
/// returned error is what carries the uncertainty. Definite refusals and
/// unsent failures mark nothing, so an ordinary refusal cannot turn into a
/// failure of the next folder read.
async fn commit_hierarchy_write(
    account: ImapAccount,
    conn: super::pool::PooledConn,
    op: AccountOperation,
    write: HierarchyWrite,
    map_err: impl FnOnce(crate::error::Error) -> AccountError + Send + 'static,
) -> Result<(), AccountError> {
    let task = tokio::spawn(async move {
        let timeout = account.command_timeout();
        let connection = conn.connection();
        let written = match &write {
            HierarchyWrite::Create(name) => connection.create(name, timeout).await,
            HierarchyWrite::Rename { from, to } => connection.rename(from, to, timeout).await,
            HierarchyWrite::Delete(name) => connection.delete(name, timeout).await,
        };
        if let Err(error) = written {
            let error = map_err(error);
            if outcome_unknown(&error) {
                account.folders.mark_personal_stale();
            }
            return Err(error);
        }
        if let Err(error) = refresh_folders(&account, connection, op).await {
            account.folders.mark_personal_stale();
            tracing::warn!(
                operation = ?op,
                error = %error,
                "IMAP folder re-LIST after a committed hierarchy write failed; \
                 the folder list re-LISTs at the next look"
            );
        }
        Ok(())
    });
    match task.await {
        Ok(result) => result,
        Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
        Err(_) => Err(op_err(op)(crate::error::Error::Internal {
            kind: crate::error::InternalFailure::Runtime(
                "hierarchy write task cancelled by runtime shutdown".into(),
            ),
            mid_exchange: Some(TransmissionState::InFlight),
        })),
    }
}

fn outcome_unknown(error: &AccountError) -> bool {
    error.chain().iter().any(|cause| {
        matches!(
            cause,
            Cause::Attempt(attempt) if attempt.transmission_state == TransmissionState::InFlight
        )
    })
}

/// Re-LIST before reading hierarchy facts when a committed write left the
/// registry stale. The re-LIST repeats no edit; if it fails, the reader
/// fails with nothing committed, and the next look tries again.
async fn reconcile_if_stale(
    account: &ImapAccount,
    op: AccountOperation,
) -> Result<(), AccountError> {
    if !account.folders.personal_stale() {
        return Ok(());
    }
    let conn = account.pool.checkout_any().await.map_err(op_err(op))?;
    refresh_folders(account, conn.connection(), op).await
}

pub(crate) fn container_create(
    account: ImapAccount,
    kind: ContainerKind,
    name: String,
    parent: Option<ContainerId>,
    // IMAP mailboxes carry no container color; accepted for trait
    // parity with the colorable (Gmail) path and ignored.
    _style: Option<bifrost_types::ContainerStyle>,
) -> AccountFuture<Result<bifrost_types::Created<ContainerId>, AccountError>> {
    Box::pin(async move {
        if !matches!(kind, ContainerKind::Folder) {
            return Err(super::error::unsupported(AccountOperation::ContainerCreate));
        }
        if parent.is_some() {
            reconcile_if_stale(&account, AccountOperation::ContainerCreate).await?;
        }
        let full_name = child_name(
            &account,
            parent.as_ref(),
            &name,
            AccountOperation::ContainerCreate,
        )?;
        let authority = parent
            .as_ref()
            .map(|parent| {
                folder_from_container(
                    &account.dav_scopes,
                    parent,
                    AccountOperation::ContainerCreate,
                )
            })
            .transpose()?;
        let walk = account.begin_walk(authority.as_ref().unwrap_or(&full_name));
        let conn = account
            .pool
            .checkout_any()
            .await
            .map_err(folder_err(&walk, AccountOperation::ContainerCreate))?;
        let id = ContainerId(full_name.account_id());
        commit_hierarchy_write(
            account.clone(),
            conn,
            AccountOperation::ContainerCreate,
            HierarchyWrite::Create(full_name),
            move |error| folder_err(&walk, AccountOperation::ContainerCreate)(error),
        )
        .await?;
        Ok(bifrost_types::Created::identified(id))
    })
}

pub(crate) fn container_rename(
    account: ImapAccount,
    container: ContainerId,
    name: String,
    // IMAP has no mailbox recolor; accepted for trait parity and ignored.
    _style: Option<bifrost_types::ContainerStyle>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let folder = folder_from_container(
            &account.dav_scopes,
            &container,
            AccountOperation::ContainerRename,
        )?;
        reconcile_if_stale(&account, AccountOperation::ContainerRename).await?;
        let new_name =
            renamed_sibling(&account, &folder, &name, AccountOperation::ContainerRename)?;
        let walk = account.begin_walk(&folder);
        let err = folder_err(&walk, AccountOperation::ContainerRename);
        let mut conn = account.pool.checkout_any().await.map_err(err)?;
        conn.deselect_target(&folder, account.command_timeout())
            .await
            .map_err(err)?;
        commit_hierarchy_write(
            account.clone(),
            conn,
            AccountOperation::ContainerRename,
            HierarchyWrite::Rename {
                from: folder,
                to: new_name,
            },
            move |error| folder_err(&walk, AccountOperation::ContainerRename)(error),
        )
        .await
    })
}

pub(crate) fn container_move(
    account: ImapAccount,
    container: ContainerId,
    new_parent: Option<ContainerId>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let folder = folder_from_container(
            &account.dav_scopes,
            &container,
            AccountOperation::ContainerMove,
        )?;
        reconcile_if_stale(&account, AccountOperation::ContainerMove).await?;
        let leaf = leaf_name(&account, &folder);
        let new_name = child_name(
            &account,
            new_parent.as_ref(),
            &leaf,
            AccountOperation::ContainerMove,
        )?;
        let destination = new_parent
            .as_ref()
            .map(|parent| {
                folder_from_container(&account.dav_scopes, parent, AccountOperation::ContainerMove)
            })
            .transpose()?;
        let walk = account.begin_walk(&folder);
        let destination_walk = destination
            .as_ref()
            .map(|folder| account.begin_walk(folder));
        let err = folder_err(&walk, AccountOperation::ContainerMove);
        let mut conn = account.pool.checkout_any().await.map_err(err)?;
        conn.deselect_target(&folder, account.command_timeout())
            .await
            .map_err(err)?;
        commit_hierarchy_write(
            account.clone(),
            conn,
            AccountOperation::ContainerMove,
            HierarchyWrite::Rename {
                from: folder,
                to: new_name,
            },
            move |error| {
                walk.pair_error(
                    error,
                    destination_walk.as_ref(),
                    super::error::ImapErrorContext::operation(AccountOperation::ContainerMove),
                )
            },
        )
        .await
    })
}

pub(crate) fn container_delete(
    account: ImapAccount,
    container: ContainerId,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let folder = folder_from_container(
            &account.dav_scopes,
            &container,
            AccountOperation::ContainerDelete,
        )?;
        let walk = account.begin_walk(&folder);
        let err = folder_err(&walk, AccountOperation::ContainerDelete);
        let mut conn = account.pool.checkout_any().await.map_err(err)?;
        conn.deselect_target(&folder, account.command_timeout())
            .await
            .map_err(err)?;
        let status = conn
            .connection()
            .status(&folder, "MESSAGES", account.command_timeout())
            .await
            .map_err(err)?;
        let non_empty = status
            .items
            .iter()
            .any(|item| matches!(item, StatusItem::Messages(count) if *count > 0));
        if non_empty {
            return Err(super::error::non_empty_mailbox(&folder));
        }
        commit_hierarchy_write(
            account.clone(),
            conn,
            AccountOperation::ContainerDelete,
            HierarchyWrite::Delete(folder),
            move |error| folder_err(&walk, AccountOperation::ContainerDelete)(error),
        )
        .await
    })
}

pub(super) fn folder_from_container(
    scopes: &super::DavScopeIndex,

    container: &ContainerId,
    op: AccountOperation,
) -> Result<MailboxName, AccountError> {
    scopes
        .imap_container(container, op)
        .map(super::ImapFolder::into_mailbox)
}

fn containers_snapshot(account: &ImapAccount) -> Vec<Container> {
    account
        .folders
        .entries()
        .into_iter()
        .map(|entry| {
            let display_name = leaf_name(account, &entry.name);
            container_from_folder_entry(&entry, display_name)
        })
        .collect()
}

/// Project one registry entry onto a `Container`. Pure over the entry plus
/// the already-resolved display name (the only piece that needs the
/// account, for INBOX aliasing), so the namespace / owner / rights
/// projection is unit-pinnable without a live connection.
///
/// A shared/other-user folder is namespaced by its owning mailbox. IMAP has
/// no separate per-owner id space - the full mailbox path IS the native id
/// in every namespace - so `owner_local_id` is that same path, and
/// `native_id` (which the cursor scope keys on) needs no re-encoding. That
/// keeps `native_id` byte-identical to the `CursorScope::Folder` string
/// `discover_cursor_scopes` emits for the same folder.
fn container_from_folder_entry(
    entry: &super::folder_registry::FolderEntry,
    display_name: String,
) -> Container {
    let native = entry.name.account_id();
    let namespace = if entry.shared_owner.is_some() {
        ContainerNamespace::Shared
    } else {
        ContainerNamespace::Personal
    };
    Container::new(
        ContainerId(native.clone()),
        ContainerKind::Folder,
        entry
            .shared_owner
            .is_none()
            .then(|| folder_role(&entry.attributes(), entry.name.as_str(), entry.delimiter()))
            .flatten(),
        Provenance {
            provider: ProtocolKind::Imap,
            kind: ContainerKind::Folder,
            native: native.clone(),
        },
        display_name,
        parent_id(entry.delimiter(), &native),
    )
    // IMAP mailboxes carry no container color, and IMAP is folder-shaped
    // (special-use maps into `role`), so `style` and `system` keep their
    // `Container::new` defaults.
    .with_namespace(namespace)
    .with_owner(entry.shared_owner.clone())
    .with_owner_local_id(entry.shared_owner.as_ref().map(|_| native.clone()))
    // RFC 4314 MYRIGHTS, captured at shared-folder discovery. `None` for a
    // personal folder or a server without ACL.
    .with_rights(entry.rights.as_ref().map(rights_from_myrights))
}

/// Project an RFC 4314 MYRIGHTS set onto the unified [`ContainerRights`].
///
/// Every member is `Some(_)`: once the server answered MYRIGHTS, the
/// absence of a letter is a definite "no", not "unreported" (the
/// unreported case is `FolderEntry::rights == None`, which never reaches
/// here). The mapping follows RFC 4314 Section 4:
///
/// The typed rights set owns the projection. RFC 4314 Section 2.1.1 says
/// virtual c/d in MYRIGHTS responses must be ignored, not expanded; granting
/// x from d could offer deletion of a shared folder without server authority.
fn rights_from_myrights(rights: &MailboxRights) -> ContainerRights {
    rights.container_rights()
}

fn parent_id(delimiter: Option<char>, native: &str) -> Option<ContainerId> {
    let delimiter = delimiter?;
    let parent = MailboxName::from_account_id(native)
        .ok()?
        .parent(delimiter)
        .ok()??;
    Some(ContainerId(parent.account_id()))
}

fn child_name(
    account: &ImapAccount,
    parent: Option<&ContainerId>,
    leaf: &str,
    op: AccountOperation,
) -> Result<MailboxName, AccountError> {
    let Some(parent) = parent else {
        return MailboxName::new(leaf.to_owned()).map_err(|e| pim_malformed(op, e.to_string()));
    };
    let parent_folder = folder_from_container(&account.dav_scopes, parent, op)?;
    let delimiter = account
        .folders
        .get(&parent_folder)
        .and_then(|entry| entry.delimiter())
        .ok_or_else(|| super::error::unsupported(op))?;
    parent_folder
        .child(delimiter, leaf)
        .map_err(|e| pim_malformed(op, e.to_string()))
}

fn renamed_sibling(
    account: &ImapAccount,
    folder: &MailboxName,
    new_leaf: &str,
    op: AccountOperation,
) -> Result<MailboxName, AccountError> {
    let delimiter = account
        .folders
        .get(folder)
        .and_then(|entry| entry.delimiter());
    let Some(delimiter) = delimiter else {
        return MailboxName::new(new_leaf.to_owned()).map_err(|e| pim_malformed(op, e.to_string()));
    };
    if let Some(parent) = folder
        .parent(delimiter)
        .map_err(|e| pim_malformed(op, e.to_string()))?
    {
        parent
            .child(delimiter, new_leaf)
            .map_err(|e| pim_malformed(op, e.to_string()))
    } else {
        MailboxName::new(new_leaf.to_owned()).map_err(|e| pim_malformed(op, e.to_string()))
    }
}

fn leaf_name(account: &ImapAccount, folder: &MailboxName) -> String {
    let delimiter = account
        .folders
        .get(folder)
        .and_then(|entry| entry.delimiter());
    crate::types::mailbox::SpecialUse::leaf_name(folder.as_str(), delimiter).to_owned()
}

/// Re-LIST the personal namespace over a connection the caller already holds.
///
/// The connection is a parameter rather than a fresh checkout on purpose: every
/// caller is mid-mutation and still holds a pooled checkout, so acquiring a
/// second one here would deadlock whenever the in-flight mutations exhaust the
/// pool cap. LIST is not mailbox-relative, so reusing the mutation's own connection
/// is safe regardless of what it has selected.
async fn refresh_folders(
    account: &ImapAccount,
    conn: &ImapConnection,
    op: AccountOperation,
) -> Result<(), AccountError> {
    let err = op_err(op);
    let profile = conn.server_profile();
    let lane = account.folders.personal_lane().await;
    let folders = factory::list_folders(conn, &account.config, &profile)
        .await
        .map_err(err)?;
    // Personal-root re-LIST only. `replace_all` would clear the shared /
    // other-user entries NAMESPACE discovery installed at open, taking their
    // owner tags and MYRIGHTS with them, so every container mutation would
    // blank the shared half of `containers_list` until the next reopen.
    lane.publish(folders);
    Ok(())
}

#[cfg(test)]
mod tests;
