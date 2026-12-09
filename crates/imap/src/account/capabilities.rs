use std::time::Duration;

use bifrost_types::{
    AccountCapabilities, BatchingPolicy, BlobRangeSupport, ConvenienceShape, CursorFreshness,
    FilterRuleShape, MutationCapabilities, MutationConcurrency, MutationReplaySafety,
    PimMethodSupport, PushCapability, QuotaSignal, RateLimitClass, StarredFlagShape,
    VersionedDoors,
};

use crate::types::{Capability, ServerProfile};
#[cfg(test)]
use crate::types::{MailboxAttribute, MailboxInfo};

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_capabilities(
    profile: &ServerProfile,
    folders: &[MailboxInfo],
    has_sieve: bool,
    contacts: Option<&AccountCapabilities>,
    calendars: Option<&AccountCapabilities>,
    submission_configured: bool,
    foreign_namespaces_advertised: bool,
    push_capacity: usize,
) -> AccountCapabilities {
    build_capabilities_for_registry(
        profile,
        &super::folder_registry::FolderRegistry::from_list(folders.to_vec()),
        has_sieve,
        contacts,
        calendars,
        submission_configured,
        foreign_namespaces_advertised,
        push_capacity,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_capabilities_for_registry(
    profile: &ServerProfile,
    folders: &super::folder_registry::FolderRegistry,
    has_sieve: bool,
    contacts: Option<&AccountCapabilities>,
    calendars: Option<&AccountCapabilities>,
    submission_configured: bool,
    foreign_namespaces_advertised: bool,
    push_capacity: usize,
) -> AccountCapabilities {
    let has_drafts = folders
        .role_folder(bifrost_types::container::FolderRole::Drafts)
        .is_some();
    let mail_set_flags = profile.supports_condstore();
    // `draft_create` needs only a Drafts folder. Its id comes from APPENDUID
    // when the server sends a usable one (UIDPLUS, or the IMAP4rev2
    // baseline), but a save without one is still a saved draft and returns
    // `Created` without an id: identity is a per-result fact, so no static
    // flag predicts it, and refusing to save on a server without UIDPLUS
    // would deny an enterprise user the save itself. Message
    // removal needs no UIDPLUS either: every removal path runs `expunge_uids_or_fall_back`,
    // which on a server without UID EXPUNGE falls back to plain EXPUNGE only
    // when `UID SEARCH DELETED` shows no foreign `\Deleted` message, and
    // otherwise refuses with the batch left flagged. A `PimMethodSupport`
    // flag means "handled", not "always succeeds", so `remove_from_container`
    // and `draft_discard` are advertised on every server; gating them on
    // UIDPLUS also left a failed post-send discard in `draft_send` (which
    // always runs the same removal) with no public method to retry it.
    let has_thread_references = profile.capabilities.iter().any(
        |cap| matches!(cap, Capability::Thread(alg) if alg.eq_ignore_ascii_case("REFERENCES")),
    );
    let mut capabilities = AccountCapabilities {
        cursor_freshness: CursorFreshness::Hybrid,
        // IMAP can fetch a BODY[] section by range, but this account does
        // not yet emit attachment BlobHandles backed by those sections.
        // Advertising range support before a caller can receive such a
        // handle is dishonest.
        blob_range: BlobRangeSupport::No,
        blob_digest_pre_download: false,
        // Push capacity is carved out of `pool_cap` and is zero at a
        // single-session cap. Advertising push the account will refuse for
        // every scope would tell bifrost-sync to try push subscribes that
        // are all refused (and the account declares no lanes anyway).
        push: if profile.supports(Capability::Idle) && push_capacity > 0 {
            PushCapability::InProcess
        } else {
            PushCapability::None
        },
        mutation: MutationCapabilities {
            concurrency: MutationConcurrency::ExpectedVersion(
                VersionedDoors::NONE.with(VersionedDoors::MAIL_SET_FLAGS, mail_set_flags),
            ),
            replay_safety: MutationReplaySafety::None,
            reassertion: bifrost_types::MutationReassertion {
                set_flags: true,
                destroy: true,
            },
        },
        batching_policy: BatchingPolicy {
            max_items: 1024,
            max_wait: Duration::from_millis(50),
            flush_on_input_close: true,
        },
        rate_limit_class: RateLimitClass::PerConnection,
        quota_signal: if profile.supports(Capability::Quota) {
            QuotaSignal::Implicit
        } else {
            QuotaSignal::None
        },
        requires_uidvalidity_recheck: true,
        historyid_expires_after: None,
        delta_token_expires_after: None,
        pim_methods: PimMethodSupport {
            category_definitions: false,
            message_reactions: false,
            add_to_container: true,
            remove_from_container: true,
            set_keyword: true,
            set_label_membership: false,
            set_category: false,
            set_extended_property: false,
            set_importance: true,
            set_is_read: true,
            send_message: submission_configured,
            attachment_upload: false,
            host_attachment: false,
            draft_create: has_drafts,
            draft_update: false,
            draft_discard: true,
            draft_send: submission_configured,
            // IMAP relay FUTURERELEASE is per-connection (advertised in
            // EHLO at send time), unknown at open. The honest snapshot
            // is `false`; an unsupporting relay surfaces a runtime
            // `Unsupported(Send)` from the smtp boundary.
            scheduled_send: false,
            scheduled_draft_send: false,
            // Graph-style shared-mailbox send routing is not modeled over
            // SMTP; a shared-mailbox send is `request.from` + relay
            // authorization. A `send_as` request is rejected at the
            // boundary.
            send_as: false,
            // The shared renderer writes it as the `Date` header.
            origination_date: true,
            caller_message_id: true,
            search: has_thread_references,
            search_messages: true,
            containers_list: true,
            container_create: true,
            container_rename: true,
            container_move: true,
            container_delete: true,
            identities_list: false,
            identity_update: false,
            vacation_get: false,
            vacation_set: false,
            quota_get: profile.supports(Capability::Quota),
            // Native thread handles resolve by SEARCH and need no THREAD
            // algorithm; REFERENCES is only required to discover snapshots.
            thread_hydrate: has_thread_references
                || profile.supports(Capability::ObjectId)
                || profile.supports(Capability::XGmExt1),
            message_hydrate: true,
            open_raw_rfc822: true,
            filters_list: has_sieve,
            filter_create: has_sieve,
            filter_update: has_sieve,
            filter_delete: has_sieve,
            filter_validate: has_sieve,
            address_books_list: false,
            contacts_list: false,
            contact_get: false,
            contact_create: false,
            contact_update: false,
            contact_delete: false,
            contact_search: false,
            contact_autocomplete: false,
            directory_search: false,
            directory_enumerate: false,
            directory_groups_list: false,
            directory_group_expand: false,
            calendars_list: false,
            events_in_range: false,
            event_get: false,
            event_create: false,
            event_update: false,
            event_delete: false,
            event_rsvp: false,
            event_search: false,
            event_autocomplete: false,
        },
        filter_rule_shape: if has_sieve {
            FilterRuleShape::Scripts
        } else {
            FilterRuleShape::None
        },
        conveniences: ConvenienceShape {
            label: bifrost_types::LabelShape::Keyword,
            folder: bifrost_types::LabelShape::ContainerMembership,
            starred: StarredFlagShape::Keyword("$flagged"),
            replied: bifrost_types::RepliedFlagShape::Keyword("$answered"),
            forwarded: bifrost_types::ForwardedFlagShape::Keyword("$forwarded"),
            mdn_sent_keyword: Some("$MDNSent"),
        },
        // From the open-time NAMESPACE response: IMAP discovers shared /
        // other-user folders only at open (no scope-lifecycle events), so
        // a reopen is the only door a post-open ACL grant can walk
        // through - and NAMESPACE is a truthful "never" signal, so a
        // personal-only server honestly reports false.
        discovers_foreign_namespaces_on_rediscovery: foreign_namespaces_advertised,
    };
    bifrost_types::account_compose::merge_capabilities(&mut capabilities, contacts, calendars);
    capabilities
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composition_projects_rsvp_and_directory_groups_without_cross_lane_leaks() {
        let profile = ServerProfile::new(Vec::new(), Vec::new());
        for enabled in [false, true] {
            let mut contacts = crate::account::test_support::stub_capabilities();
            let mut calendars = contacts.clone();
            contacts.pim_methods.directory_groups_list = enabled;
            contacts.pim_methods.directory_group_expand = enabled;
            contacts.pim_methods.event_rsvp = !enabled;
            contacts.mutation.concurrency =
                MutationConcurrency::ExpectedVersion(VersionedDoors::EVENT_RSVP);
            calendars.pim_methods.event_rsvp = enabled;
            calendars.pim_methods.directory_groups_list = !enabled;
            calendars.mutation.concurrency = MutationConcurrency::ExpectedVersion(
                VersionedDoors::NONE.with(VersionedDoors::EVENT_RSVP, enabled),
            );
            let caps = build_capabilities(
                &profile,
                &[],
                false,
                Some(&contacts),
                Some(&calendars),
                false,
                false,
                1,
            );
            assert_eq!(caps.pim_methods.directory_groups_list, enabled);
            assert_eq!(caps.pim_methods.directory_group_expand, enabled);
            assert_eq!(caps.pim_methods.event_rsvp, enabled);
            assert_eq!(
                caps.mutation
                    .concurrency
                    .versioned_doors()
                    .contains(VersionedDoors::EVENT_RSVP),
                enabled,
            );
        }
    }

    #[test]
    fn caller_delete_capabilities_follow_only_the_correct_composed_backend() {
        let profile = ServerProfile::new(Vec::new(), Vec::new());
        for (contact_delete, event_delete) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let mut contacts = crate::account::test_support::stub_capabilities();
            contacts.mutation.concurrency = MutationConcurrency::ExpectedVersion(
                VersionedDoors::NONE
                    .with(VersionedDoors::CONTACT_DELETE, contact_delete)
                    .union(VersionedDoors::EVENT_DELETE),
            );
            let mut calendars = crate::account::test_support::stub_capabilities();
            calendars.mutation.concurrency = MutationConcurrency::ExpectedVersion(
                VersionedDoors::CONTACT_DELETE.with(VersionedDoors::EVENT_DELETE, event_delete),
            );
            let caps = build_capabilities(
                &profile,
                &[],
                false,
                Some(&contacts),
                Some(&calendars),
                false,
                false,
                1,
            );
            let expected = if contact_delete || event_delete {
                MutationConcurrency::ExpectedVersion(
                    VersionedDoors::NONE
                        .with(VersionedDoors::CONTACT_DELETE, contact_delete)
                        .with(VersionedDoors::EVENT_DELETE, event_delete),
                )
            } else {
                MutationConcurrency::ExpectedVersion(VersionedDoors::NONE)
            };
            assert_eq!(caps.mutation.concurrency, expected);
        }
    }

    #[test]
    fn caller_version_capabilities_follow_the_composed_update_doors() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        for (contact_update, event_update) in [(true, false), (false, true), (true, true)] {
            let mut contacts = crate::account::test_support::stub_capabilities();
            contacts.mutation.concurrency = MutationConcurrency::ExpectedVersion(
                VersionedDoors::NONE.with(VersionedDoors::CONTACT_UPDATE, contact_update),
            );
            let mut calendars = crate::account::test_support::stub_capabilities();
            calendars.mutation.concurrency = MutationConcurrency::ExpectedVersion(
                VersionedDoors::NONE.with(VersionedDoors::EVENT_UPDATE, event_update),
            );
            let caps = build_capabilities(
                &profile,
                &[],
                false,
                Some(&contacts),
                Some(&calendars),
                false,
                false,
                1,
            );
            assert_eq!(
                caps.mutation.concurrency,
                MutationConcurrency::ExpectedVersion(
                    VersionedDoors::NONE
                        .with(VersionedDoors::CONTACT_UPDATE, contact_update)
                        .with(VersionedDoors::EVENT_UPDATE, event_update),
                )
            );
        }
    }

    #[test]
    fn capability_builder_sets_imap_tier_values() {
        let profile = ServerProfile::new(
            vec![Capability::Idle, Capability::Condstore, Capability::Quota],
            Vec::new(),
        );
        let caps = build_capabilities(&profile, &[], false, None, None, false, false, 1);
        assert_eq!(caps.cursor_freshness, CursorFreshness::Hybrid);
        assert_eq!(caps.blob_range, BlobRangeSupport::No);
        assert_eq!(caps.push, PushCapability::InProcess);
        assert_eq!(
            caps.mutation.concurrency,
            MutationConcurrency::ExpectedVersion(VersionedDoors::MAIL_SET_FLAGS)
        );
        assert_eq!(caps.mutation.replay_safety, MutationReplaySafety::None);
        assert_eq!(
            caps.mutation.reassertion,
            bifrost_types::MutationReassertion {
                set_flags: true,
                destroy: true
            }
        );
        assert_eq!(caps.filter_rule_shape, FilterRuleShape::None);
        assert!(!caps.pim_methods.filters_list);
        assert!(!caps.pim_methods.address_books_list);
        assert!(!caps.pim_methods.contacts_list);
        assert!(!caps.pim_methods.contact_get);
        assert!(!caps.pim_methods.contact_create);
        assert!(!caps.pim_methods.contact_update);
        assert!(!caps.pim_methods.contact_delete);
        assert!(!caps.pim_methods.contact_search);
        assert!(!caps.pim_methods.contact_autocomplete);
        assert!(caps.pim_methods.open_raw_rfc822);
        assert!(caps.pim_methods.set_importance);
        assert_eq!(caps.conveniences.label, bifrost_types::LabelShape::Keyword);
        assert_eq!(
            caps.conveniences.folder,
            bifrost_types::LabelShape::ContainerMembership
        );
        assert_eq!(caps.conveniences.mdn_sent_keyword, Some("$MDNSent"));
        assert!(caps.requires_uidvalidity_recheck);
    }

    #[test]
    fn capability_builder_leaves_mutation_concurrency_none_without_condstore() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        let caps = build_capabilities(&profile, &[], false, None, None, false, false, 1);
        assert_eq!(
            caps.mutation.concurrency,
            MutationConcurrency::ExpectedVersion(VersionedDoors::NONE)
        );
    }

    #[test]
    fn capability_builder_advertises_sieve_when_configured() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        let caps = build_capabilities(&profile, &[], true, None, None, false, false, 1);
        assert_eq!(caps.filter_rule_shape, FilterRuleShape::Scripts);
        assert!(caps.pim_methods.filters_list);
        assert!(caps.pim_methods.filter_create);
        assert!(caps.pim_methods.filter_update);
        assert!(caps.pim_methods.filter_delete);
        assert!(caps.pim_methods.filter_validate);
    }

    #[test]
    fn directory_capabilities_copy_the_contact_backend_only() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        for (search, enumerate) in [(false, false), (true, false), (true, true)] {
            let mut sub = crate::account::test_support::stub_capabilities();
            sub.pim_methods.directory_search = search;
            sub.pim_methods.directory_enumerate = enumerate;
            let caps = build_capabilities(&profile, &[], false, Some(&sub), None, false, false, 1);
            assert_eq!(caps.pim_methods.directory_search, search);
            assert_eq!(caps.pim_methods.directory_enumerate, enumerate);
            let calendar_only =
                build_capabilities(&profile, &[], false, None, Some(&sub), false, false, 1);
            assert!(!calendar_only.pim_methods.directory_search);
            assert!(!calendar_only.pim_methods.directory_enumerate);
        }
    }

    /// Minimal capability snapshot for a composed sub-account, with all
    /// contact flags on and all calendar flags off (the carddav shape).
    fn contacts_snapshot() -> AccountCapabilities {
        let mut caps = crate::account::test_support::stub_capabilities();
        caps.pim_methods.address_books_list = true;
        caps.pim_methods.contacts_list = true;
        caps.pim_methods.contact_get = true;
        caps.pim_methods.contact_create = true;
        caps.pim_methods.contact_update = true;
        caps.pim_methods.contact_delete = true;
        caps.pim_methods.contact_search = true;
        caps.pim_methods.contact_autocomplete = true;
        caps
    }

    #[test]
    fn capability_builder_advertises_contacts_when_carddav_configured() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        let sub = contacts_snapshot();
        let caps = build_capabilities(&profile, &[], false, Some(&sub), None, false, false, 1);
        assert!(caps.pim_methods.address_books_list);
        assert!(caps.pim_methods.contacts_list);
        assert!(caps.pim_methods.contact_get);
        assert!(caps.pim_methods.contact_create);
        assert!(caps.pim_methods.contact_update);
        assert!(caps.pim_methods.contact_delete);
        assert!(caps.pim_methods.contact_search);
        assert!(caps.pim_methods.contact_autocomplete);
        // Calendar flags stay false with no calendars sub.
        assert!(!caps.pim_methods.calendars_list);
        assert!(!caps.pim_methods.event_rsvp);
    }

    #[test]
    fn capability_builder_copies_real_sub_account_flags() {
        // A calendars sub that does NOT support event_rsvp must yield a
        // composed capability with event_rsvp = false, proving the
        // snapshot is copied field-by-field rather than blanket-true.
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        let mut calendars = crate::account::test_support::stub_capabilities();
        calendars.pim_methods.calendars_list = true;
        calendars.pim_methods.events_in_range = true;
        calendars.pim_methods.event_get = true;
        calendars.pim_methods.event_rsvp = false; // unsupported by this provider

        let caps = build_capabilities(
            &profile,
            &[],
            false,
            None,
            Some(&calendars),
            false,
            false,
            1,
        );
        assert!(caps.pim_methods.calendars_list);
        assert!(caps.pim_methods.event_get);
        assert!(
            !caps.pim_methods.event_rsvp,
            "an unsupported sub-account flag must not be advertised true",
        );
        // IMAP-owned mail flags are untouched by the calendar merge.
        assert!(caps.pim_methods.message_hydrate);
        assert!(caps.pim_methods.search_messages);
    }

    #[test]
    fn capabilities_send_flag_tracks_submission() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());

        let without = build_capabilities(&profile, &[], false, None, None, false, false, 1);
        assert!(!without.pim_methods.send_message);
        assert!(!without.pim_methods.draft_send);

        let with = build_capabilities(&profile, &[], false, None, None, true, false, 1);
        assert!(with.pim_methods.send_message);
        assert!(with.pim_methods.draft_send);
        // Submission does not turn on uploaded-attachment support (A6).
        assert!(!with.pim_methods.attachment_upload);
    }

    #[test]
    fn foreign_namespace_flag_flows_through_verbatim() {
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        let without = build_capabilities(&profile, &[], false, None, None, false, false, 1);
        assert!(!without.discovers_foreign_namespaces_on_rediscovery);
        let with = build_capabilities(&profile, &[], false, None, None, false, true, 1);
        assert!(with.discovers_foreign_namespaces_on_rediscovery);
    }

    fn mailbox(name: &str, attributes: Vec<MailboxAttribute>) -> MailboxInfo {
        MailboxInfo {
            name: crate::types::MailboxName::new(name).expect("valid mailbox"),
            delimiter: Some('/'),
            attributes,
            ..Default::default()
        }
    }

    // `draft_create` APPENDs to Drafts, so the flag follows the Drafts role
    // resolver; the role must not be missed under a singular name.
    #[test]
    fn singular_draft_name_is_advertised() {
        let profile = ServerProfile::new(vec![Capability::UidPlus], Vec::new());
        let caps = build_capabilities(
            &profile,
            &[mailbox("Draft", Vec::new())],
            false,
            None,
            None,
            false,
            false,
            1,
        );
        assert!(caps.pim_methods.draft_create);
    }

    #[test]
    fn draft_create_requires_a_drafts_folder_and_not_uidplus() {
        let with_uidplus = ServerProfile::new(vec![Capability::UidPlus], Vec::new());
        let without_uidplus = ServerProfile::new(Vec::new(), Vec::new());
        let drafts = [mailbox("Drafts", Vec::new())];
        let special_use = [mailbox("Brouillons", vec![MailboxAttribute::Drafts])];

        let caps = build_capabilities(&with_uidplus, &drafts, false, None, None, false, false, 1);
        assert!(caps.pim_methods.draft_create, "name match plus UIDPLUS");

        let caps = build_capabilities(
            &with_uidplus,
            &special_use,
            false,
            None,
            None,
            false,
            false,
            1,
        );
        assert!(
            caps.pim_methods.draft_create,
            "a localized Drafts folder is found by its SPECIAL-USE attribute",
        );

        let caps = build_capabilities(
            &without_uidplus,
            &drafts,
            false,
            None,
            None,
            false,
            false,
            1,
        );
        assert!(
            caps.pim_methods.draft_create,
            "without UIDPLUS a save still succeeds, returning Created without an id",
        );

        let caps = build_capabilities(&with_uidplus, &[], false, None, None, false, false, 1);
        assert!(!caps.pim_methods.draft_create, "nowhere to APPEND a draft");
    }

    #[test]
    fn drafts_name_fallback_uses_the_list_delimiter() {
        let profile = ServerProfile::new(vec![Capability::UidPlus], Vec::new());
        let mut drafts = mailbox("INBOX.Drafts", Vec::new());
        drafts.delimiter = Some('.');
        let caps = build_capabilities(&profile, &[drafts], false, None, None, false, false, 1);
        assert!(caps.pim_methods.draft_create);
    }

    // Thread search and thread hydration are implemented over the THREAD
    // command with the REFERENCES algorithm; a server offering only
    // ORDEREDSUBJECT must not have them advertised.
    #[test]
    fn thread_backed_methods_require_thread_references() {
        let references = ServerProfile::new(
            vec![Capability::from_imap_str("THREAD=REFERENCES")],
            Vec::new(),
        );
        let caps = build_capabilities(&references, &[], false, None, None, false, false, 1);
        assert!(caps.pim_methods.search);
        assert!(caps.pim_methods.thread_hydrate);

        // The capability match is case-insensitive on the algorithm name.
        let lowercase = ServerProfile::new(
            vec![Capability::from_imap_str("THREAD=references")],
            Vec::new(),
        );
        let caps = build_capabilities(&lowercase, &[], false, None, None, false, false, 1);
        assert!(caps.pim_methods.search);

        let ordered_subject = ServerProfile::new(
            vec![Capability::from_imap_str("THREAD=ORDEREDSUBJECT")],
            Vec::new(),
        );
        let caps = build_capabilities(&ordered_subject, &[], false, None, None, false, false, 1);
        assert!(!caps.pim_methods.search);
        assert!(!caps.pim_methods.thread_hydrate);
        // Per-message search does not need THREAD at all.
        assert!(caps.pim_methods.search_messages);
    }

    #[test]
    fn push_and_quota_track_their_server_capabilities() {
        let bare = ServerProfile::new(Vec::new(), Vec::new());
        let caps = build_capabilities(&bare, &[], false, None, None, false, false, 1);
        assert_eq!(caps.push, PushCapability::None, "IDLE is what drives push");
        assert_eq!(caps.quota_signal, QuotaSignal::None);
        assert!(!caps.pim_methods.quota_get);

        let quota = ServerProfile::new(vec![Capability::Quota], Vec::new());
        let caps = build_capabilities(&quota, &[], false, None, None, false, false, 1);
        assert_eq!(caps.quota_signal, QuotaSignal::Implicit);
        assert!(caps.pim_methods.quota_get);
    }

    #[test]
    fn removal_and_draft_create_are_advertised_without_uidplus() {
        // Removal runs the guarded plain-EXPUNGE fallback without UIDPLUS,
        // and draft_create saves without APPENDUID, so both are handled on a
        // bare server with a Drafts folder.
        let bare = ServerProfile::new(Vec::new(), Vec::new());
        let drafts = [mailbox("Drafts", Vec::new())];
        let caps = build_capabilities(&bare, &drafts, false, None, None, false, false, 1);
        assert!(caps.pim_methods.remove_from_container);
        assert!(caps.pim_methods.draft_discard);
        assert!(caps.pim_methods.draft_create);

        let uidplus = ServerProfile::new(vec![Capability::UidPlus], Vec::new());
        let caps = build_capabilities(&uidplus, &[], false, None, None, false, false, 1);
        assert!(caps.pim_methods.remove_from_container);
        assert!(caps.pim_methods.draft_discard);

        let rev2 = ServerProfile::new(vec![Capability::Imap4Rev2], vec!["IMAP4REV2".to_owned()]);
        let drafts = [mailbox("Drafts", Vec::new())];
        let caps = build_capabilities(&rev2, &drafts, false, None, None, false, false, 1);
        assert!(caps.pim_methods.remove_from_container);
        assert!(caps.pim_methods.draft_discard);
        assert!(caps.pim_methods.draft_create);
    }

    #[test]
    fn scheduled_send_flag_stays_false_with_submission_configured() {
        // IMAP relay FUTURERELEASE is per-connection (EHLO at send
        // time), unknown at open. The capability snapshot is the honest
        // `false` even when submission is configured; support is decided
        // at send time by the smtp boundary.
        let profile = ServerProfile::new(vec![Capability::Idle], Vec::new());
        let with_submission = build_capabilities(&profile, &[], false, None, None, true, false, 1);
        assert!(!with_submission.pim_methods.scheduled_send);
    }

    #[test]
    fn push_is_not_advertised_without_push_capacity() {
        for (idle, capacity, expected) in [
            (true, 0, PushCapability::None),
            (true, 1, PushCapability::InProcess),
            (false, 1, PushCapability::None),
        ] {
            let profile = ServerProfile::new(
                if idle {
                    vec![Capability::Idle]
                } else {
                    Vec::new()
                },
                Vec::new(),
            );
            assert_eq!(
                build_capabilities(&profile, &[], false, None, None, false, false, capacity).push,
                expected
            );
        }
    }
}
