//! `Account` convenience-layer dispatch tests.
//!
//! The blanket AccountConveniences extension reads provider declarations for
//! starred, replied, forwarded, MDN and label dispatch. Tests retain each
//! provider's primitive arguments and verify custom declaration values too.
//!
//! The stub records every primitive invocation as a string; each test
//! asserts exactly which primitive fired and with which arguments.

use std::sync::Mutex;

use bifrost_types::{
    Account, AccountCapabilities, AccountError, AccountErrorBuilder, AccountErrorKind,
    AccountFuture, AccountOperation, AccountStream, AttachmentHandle, BatchingPolicy, BlobHandle,
    BlobRangeSupport, ByteRange, Calendar, CalendarEvent, Change, ChangeCursor, CloudUploadMeta,
    ContactCard, ContactCreate, ContactId, ContactPatch, ContactSearchRequest, ContainerId,
    ContainerKind, ConvenienceShape, CursorDescriptor, CursorEstablishment, CursorFreshness,
    CursorScope, DraftHandle, DraftPatch, EventCreate, EventId, EventPatch, EventRange,
    EventSearchRequest, FilterRuleShape, FilterValidation, FlagOp, HostedAttachment,
    HydratedObject, HydrationProjection, Identity, IdentityId, IdentityPatch, Importance,
    InventoryEvent, InventoryPartition, ItemOutcome, Label, MembershipScope, Message,
    MutationCapabilities, MutationConcurrency, MutationReplaySafety, MutationTarget, ObjectId,
    Page, PimMethodSupport, PrimaryCause, Priority, Projection, ProtocolKind, Provenance,
    PushCapability, QuotaInfo, QuotaSignal, RateLimitClass, RequestCause, RsvpStatus,
    ScopeLifecycleEvent, SearchRequest, SendReceipt, SendRequest, ServerFilter, ServerFilterCreate,
    ServerFilterId, ServerFilterPatch, StarredFlagShape, SubscriptionHandle, SyncEvent,
    ThreadHydration, ThreadId, VacationConfig,
};
use bifrost_types::{AccountConveniences, LabelShape};
use bytes::Bytes;
use futures::stream::{self, StreamExt};

fn unsupported(op: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Unsupported {
        operation: op,
    }))
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

fn caps_with(conveniences: ConvenienceShape) -> AccountCapabilities {
    AccountCapabilities {
        cursor_freshness: CursorFreshness::ServerIssued,
        blob_range: BlobRangeSupport::No,
        blob_digest_pre_download: false,
        push: PushCapability::None,
        mutation: MutationCapabilities {
            concurrency: MutationConcurrency::ExpectedVersion(bifrost_types::VersionedDoors::NONE),
            replay_safety: MutationReplaySafety::None,
            reassertion: bifrost_types::MutationReassertion::NONE,
        },
        batching_policy: BatchingPolicy {
            max_items: 100,
            max_wait: std::time::Duration::from_millis(50),
            flush_on_input_close: true,
        },
        rate_limit_class: RateLimitClass::Generous,
        quota_signal: QuotaSignal::None,
        requires_uidvalidity_recheck: false,
        historyid_expires_after: None,
        delta_token_expires_after: None,
        pim_methods: PimMethodSupport::default(),
        filter_rule_shape: FilterRuleShape::None,
        conveniences,
        discovers_foreign_namespaces_on_rediscovery: false,
    }
}

/// Recorder stub: the label/flag primitives log their arguments and
/// succeed; everything else answers `Unsupported`.
struct RecorderAccount {
    caps: AccountCapabilities,
    calls: Mutex<Vec<String>>,
}

impl RecorderAccount {
    fn with_conveniences(conveniences: ConvenienceShape) -> Self {
        Self {
            caps: caps_with(conveniences),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn record(&self, call: String) {
        self.calls.lock().expect("poisoned").push(call);
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("poisoned").clone()
    }
}

fn ok_future() -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async { Ok(()) })
}

impl Account for RecorderAccount {
    fn protocol(&self) -> bifrost_types::Protocol {
        bifrost_types::Protocol::Unknown
    }

    fn capabilities(&self) -> &AccountCapabilities {
        &self.caps
    }

    fn set_priority(&self, _priority: Priority) {}

    fn set_bandwidth_cap(&self, _bps: Option<bifrost_types::BandwidthCap>) {}

    fn describe_cursor(&self, _cursor: &ChangeCursor) -> CursorDescriptor {
        unreachable!("describe_cursor not exercised by dispatch tests")
    }

    fn discover_cursor_scopes(&self) -> AccountStream<SyncEvent<CursorScope>> {
        Box::pin(stream::empty())
    }

    fn discover_memberships(&self) -> AccountStream<SyncEvent<MembershipScope>> {
        Box::pin(stream::empty())
    }

    fn scope_lifecycle_stream(&self) -> AccountStream<ScopeLifecycleEvent> {
        Box::pin(stream::empty())
    }

    fn establish_initial_cursor(
        &self,
        _scope: CursorScope,
    ) -> AccountFuture<Result<CursorEstablishment, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EstablishCursor)) })
    }

    fn inventory_stream(&self, scope: CursorScope) -> AccountStream<InventoryEvent> {
        self.record("inventory_stream".into());
        Box::pin(stream::once(async move {
            InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(scope),
                None,
                bifrost_types::PartitionEnd::Exhausted,
            ))
        }))
    }

    fn inventory_resume_stream(
        &self,
        _cursor: ChangeCursor,
    ) -> Option<AccountStream<InventoryEvent>> {
        Some(Box::pin(stream::empty()))
    }

    fn get_stream(
        &self,
        _ids: AccountStream<ObjectId>,
        _projection: Projection,
    ) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>> {
        Box::pin(stream::empty())
    }

    fn changes_stream(&self, _cursor: ChangeCursor) -> AccountStream<SyncEvent<Change>> {
        Box::pin(stream::empty())
    }

    fn push_subscribe(
        &self,
        _scopes: &[CursorScope],
    ) -> AccountFuture<Result<bifrost_types::PushSubscription, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::PushSubscribe)) })
    }

    fn push_unsubscribe(
        &self,
        _handle: SubscriptionHandle,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::PushUnsubscribe)) })
    }

    fn push_stream(
        &self,
        lane: bifrost_types::PushLane,
        _stop: bifrost_types::SessionStop,
        _gate: bifrost_types::PushGate,
    ) -> AccountStream<bifrost_types::PushSessionEvent> {
        Box::pin(futures::stream::iter([
            bifrost_types::PushSessionEvent::Failed(bifrost_types::push_lane_contract_error(
                self.protocol(),
                lane,
                "not a lane of this account",
            )),
        ]))
    }

    fn open_blob(&self, _handle: BlobHandle) -> AccountStream<SyncEvent<Bytes>> {
        Box::pin(stream::empty())
    }

    fn open_blob_range(
        &self,
        _handle: BlobHandle,
        _range: ByteRange,
    ) -> AccountStream<SyncEvent<Bytes>> {
        Box::pin(stream::empty())
    }

    fn open_raw_rfc822(&self, _message: ObjectId) -> AccountStream<SyncEvent<Bytes>> {
        Box::pin(stream::empty())
    }

    fn bulk_set_flags(
        &self,
        _targets: AccountStream<ObjectId>,
        _stop: bifrost_types::BulkStop,
        _op: FlagOp,
    ) -> bifrost_types::BulkMutationStream {
        Box::pin(stream::empty())
    }

    fn bulk_move(
        &self,
        _targets: AccountStream<ObjectId>,
        _stop: bifrost_types::BulkStop,
        _destination: MembershipScope,
    ) -> bifrost_types::BulkMutationStream {
        Box::pin(stream::empty())
    }

    fn bulk_destroy(
        &self,
        _targets: AccountStream<ObjectId>,
        _stop: bifrost_types::BulkStop,
    ) -> bifrost_types::BulkMutationStream {
        Box::pin(stream::empty())
    }

    fn close(&self) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Ok(()) })
    }

    // ---- recorded primitives the conveniences dispatch into ----

    fn add_to_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!("add_to_container:{target:?}:{}", container.0));
        ok_future()
    }

    fn remove_from_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!("remove_from_container:{target:?}:{}", container.0));
        ok_future()
    }

    fn set_keyword(
        &self,
        target: MutationTarget,
        keyword: bifrost_types::Flag,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!("set_keyword:{target:?}:{keyword}:{value}"));
        ok_future()
    }

    fn set_label_membership(
        &self,
        target: MutationTarget,
        label: ContainerId,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!(
            "set_label_membership:{target:?}:{}:{value}",
            label.0
        ));
        ok_future()
    }

    fn set_category(
        &self,
        target: MutationTarget,
        category: String,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!("set_category:{target:?}:{category}:{value}"));
        ok_future()
    }

    fn set_extended_property(
        &self,
        target: MutationTarget,
        property_id: String,
        value: Option<String>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!(
            "set_extended_property:{target:?}:{property_id}:{value:?}"
        ));
        ok_future()
    }

    fn set_is_read(
        &self,
        target: MutationTarget,
        is_read: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.record(format!("set_is_read:{target:?}:{is_read}"));
        ok_future()
    }

    fn set_importance(
        &self,
        _target: MutationTarget,
        _level: Importance,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::SetImportance)) })
    }

    // ---- remaining required methods: unsupported stubs ----

    fn send_message(
        &self,
        _request: SendRequest,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::Send)) })
    }

    fn attachment_upload(
        &self,
        _bytes: AccountStream<Result<Bytes, AccountError>>,
        _mime: String,
    ) -> AccountFuture<Result<AttachmentHandle, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::AttachmentUpload)) })
    }

    fn host_attachment(
        &self,
        _bytes: Bytes,
        _meta: CloudUploadMeta,
    ) -> AccountFuture<Result<HostedAttachment, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::HostAttachment)) })
    }

    fn draft_create(
        &self,
        _patch: DraftPatch,
    ) -> AccountFuture<Result<bifrost_types::Created<DraftHandle>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DraftCreate)) })
    }

    fn draft_update(
        &self,
        _draft: DraftHandle,
        _patch: bifrost_types::DraftEdit,
    ) -> AccountFuture<Result<bifrost_types::DraftUpdated, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DraftUpdate)) })
    }

    fn draft_discard(&self, _draft: DraftHandle) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DraftDiscard)) })
    }

    fn draft_send(
        &self,
        _draft: DraftHandle,
        _save_to_sent: Option<bool>,
        _scheduled: Option<std::time::SystemTime>,
        _origination_date: Option<std::time::SystemTime>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DraftSend)) })
    }

    fn cancel_scheduled_send(
        &self,
        _handle: bifrost_types::ScheduledSendHandle,
    ) -> AccountFuture<Result<bifrost_types::CancelSendReceipt, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::CancelScheduledSend)) })
    }

    fn reschedule_send(
        &self,
        _handle: bifrost_types::ScheduledSendHandle,
        _scheduled: std::time::SystemTime,
    ) -> AccountFuture<Result<bifrost_types::ScheduledSendHandle, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::RescheduleSend)) })
    }

    fn search(
        &self,
        _request: SearchRequest,
    ) -> AccountFuture<Result<bifrost_types::ThreadSearchPage, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::Search)) })
    }

    fn search_messages(
        &self,
        _request: SearchRequest,
    ) -> AccountFuture<Result<Page<ObjectId>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::SearchMessages)) })
    }

    fn containers_list(&self) -> AccountFuture<Result<bifrost_types::ContainerList, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContainersList)) })
    }

    fn container_create(
        &self,
        _kind: ContainerKind,
        _name: String,
        _parent: Option<ContainerId>,
        _style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<bifrost_types::Created<ContainerId>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContainerCreate)) })
    }

    fn container_rename(
        &self,
        _container: ContainerId,
        _name: String,
        _style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContainerRename)) })
    }

    fn container_move(
        &self,
        _container: ContainerId,
        _new_parent: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContainerMove)) })
    }

    fn container_delete(&self, _container: ContainerId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContainerDelete)) })
    }

    fn identities_list(&self) -> AccountFuture<Result<Vec<Identity>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::IdentitiesList)) })
    }

    fn identity_update(
        &self,
        _identity: IdentityId,
        _patch: IdentityPatch,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::IdentityUpdate)) })
    }

    fn vacation_get(&self) -> AccountFuture<Result<Option<VacationConfig>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::VacationGet)) })
    }

    fn vacation_set(&self, _config: VacationConfig) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::VacationSet)) })
    }

    fn quota_get(&self) -> AccountFuture<Result<Option<QuotaInfo>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::QuotaGet)) })
    }

    fn filters_list(&self) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::FiltersList)) })
    }

    fn filter_create(
        &self,
        _filter: ServerFilterCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::FilterCreate)) })
    }

    fn filter_update(
        &self,
        _filter: ServerFilterId,
        _patch: ServerFilterPatch,
    ) -> AccountFuture<Result<bifrost_types::Updated, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::FilterUpdate)) })
    }

    fn filter_delete(&self, _filter: ServerFilterId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::FilterDelete)) })
    }

    fn filter_validate(
        &self,
        _filter: ServerFilterCreate,
    ) -> AccountFuture<Result<FilterValidation, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::FilterValidate)) })
    }

    fn address_books_list(
        &self,
    ) -> AccountFuture<Result<Vec<bifrost_types::AddressBook>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::AddressBooksList)) })
    }

    fn contacts_list(
        &self,
        _address_book: Option<bifrost_types::AddressBookId>,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContactsList)) })
    }

    fn contact_get(&self, _contact: ContactId) -> AccountFuture<Result<ContactCard, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContactGet)) })
    }

    fn contact_create(
        &self,
        _contact: ContactCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ContactId>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContactCreate)) })
    }

    fn contact_create_preflight(
        &self,
        _contact: ContactCreate,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContactCreate)) })
    }

    fn contact_update(
        &self,
        _contact: ContactId,
        _patch: ContactPatch,
    ) -> AccountFuture<Result<bifrost_types::ContactUpdated, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContactUpdate)) })
    }

    fn contact_delete(&self, _contact: ContactId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::ContactDelete)) })
    }

    /// Records the limit the autocomplete convenience threaded through
    /// and returns an empty single page.
    fn contact_search(
        &self,
        request: ContactSearchRequest,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        self.record(format!(
            "contact_search:{}:{:?}",
            request.query, request.limit
        ));
        Box::pin(async { Ok(Page::single(Vec::new(), Vec::new(), Vec::new())) })
    }

    fn directory_search(
        &self,
        _query: String,
        _limit: Option<u32>,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<bifrost_types::DirectoryCard>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DirectorySearch)) })
    }

    fn directory_groups_list(
        &self,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<bifrost_types::DirectoryGroup>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DirectoryGroupsList)) })
    }

    fn directory_group_expand(
        &self,
        _group: bifrost_types::DirectoryGroupId,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<bifrost_types::DirectoryGroupMember>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::DirectoryGroupExpand)) })
    }

    fn calendars_list(&self) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::CalendarsList)) })
    }

    fn events_in_range(
        &self,
        _range: EventRange,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EventsInRange)) })
    }

    fn event_get(&self, _event: EventId) -> AccountFuture<Result<CalendarEvent, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EventGet)) })
    }

    fn event_create(
        &self,
        _event: EventCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EventCreate)) })
    }

    fn event_update(
        &self,
        _event: EventId,
        _patch: EventPatch,
    ) -> AccountFuture<Result<bifrost_types::EventUpdated, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EventUpdate)) })
    }

    fn event_delete(&self, _event: EventId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EventDelete)) })
    }

    fn event_rsvp(
        &self,
        _event: EventId,
        _status: RsvpStatus,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::EventRsvp)) })
    }

    /// Records the limit and returns an empty page, mirroring
    /// `contact_search`.
    fn event_search(
        &self,
        request: EventSearchRequest,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        self.record(format!(
            "event_search:{}:{:?}",
            request.query, request.limit
        ));
        Box::pin(async { Ok(Page::single(Vec::new(), Vec::new(), Vec::new())) })
    }

    fn thread_hydrate(
        &self,
        _thread: ThreadId,
    ) -> AccountFuture<Result<ThreadHydration, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::HydrateThread)) })
    }

    fn message_hydrate(
        &self,
        _message: ObjectId,
        _projection: HydrationProjection,
    ) -> AccountFuture<Result<Message, AccountError>> {
        Box::pin(async { Err(unsupported(AccountOperation::HydrateMessage)) })
    }
}

#[test]
fn default_inventory_cursor_classifier_delegates_to_resume_hook() {
    let cursor = ChangeCursor {
        scope: CursorScope::Account,
        server_state: bifrost_types::OpaqueChangeState {
            protocol: ProtocolKind::Gmail,
            envelope_version: bifrost_types::PayloadVersion::new(1),
            bytes: Vec::new(),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(
            bifrost_types::CHANGE_CURSOR_ENVELOPE_VERSION,
        ),
    };
    assert!(Account::is_inventory_cursor(
        &RecorderAccount::with_conveniences(ConvenienceShape::default()),
        &cursor,
    ));
}

fn target() -> MutationTarget {
    MutationTarget::Message(ObjectId("m-1".into()))
}

fn label(provider: ProtocolKind, kind: ContainerKind, id: &str, native: &str) -> Label {
    Label::new(
        ContainerId(id.into()),
        Provenance {
            provider,
            kind,
            native: native.into(),
        },
        "display".into(),
        None,
    )
}

fn assert_unsupported(err: &AccountError, op: AccountOperation) {
    assert_eq!(
        err.kind(),
        &AccountErrorKind::Unsupported(op),
        "expected Unsupported({op:?}), got {:?}",
        err.kind()
    );
}

// ---------- set_starred ----------

#[tokio::test]
async fn set_starred_keyword_shape_flips_dollar_flagged() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        starred: StarredFlagShape::Keyword("$flagged"),
        ..ConvenienceShape::default()
    });
    account.set_starred(target(), true).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!("set_keyword:{:?}:$flagged:true", target())]
    );
}

#[tokio::test]
async fn set_starred_label_shape_flips_the_starred_label() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        starred: StarredFlagShape::LabelMembership("STARRED"),
        ..ConvenienceShape::default()
    });
    account.set_starred(target(), false).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!("set_label_membership:{:?}:STARRED:false", target())]
    );
}

#[tokio::test]
async fn set_starred_category_shape_sends_the_dollar_flagged_sentinel() {
    // Graph's `set_category` special-cases the "$flagged" category
    // name (its `is_starred_category`) into a `flag.flagStatus` PATCH.
    // The convenience side of that contract is that Category dispatch
    // sends exactly "$flagged" - change it and Graph starts writing a
    // literal category named "$flagged" onto messages.
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        starred: StarredFlagShape::Category("$flagged"),
        ..ConvenienceShape::default()
    });
    account.set_starred(target(), true).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!("set_category:{:?}:$flagged:true", target())]
    );
}

#[tokio::test]
async fn set_starred_none_shape_is_unsupported() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let err = account.set_starred(target(), true).await.expect_err("err");
    assert_unsupported(&err, AccountOperation::SetStarred);
    assert!(account.calls().is_empty(), "no primitive may fire");
}

// ---------- mark_replied / mark_forwarded / mark_mdn_sent ----------

#[tokio::test]
async fn mark_replied_keyword_path_flips_dollar_answered() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        replied: bifrost_types::RepliedFlagShape::Keyword("$answered"),
        ..ConvenienceShape::default()
    });
    account
        .mark_replied(ObjectId("m-1".into()))
        .await
        .expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!("set_keyword:{:?}:$answered:true", target())]
    );
}

#[tokio::test]
async fn mark_replied_extended_property_path_writes_last_verb_102() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        replied: bifrost_types::RepliedFlagShape::ExtendedProperty {
            name: "PR_LAST_VERB_EXECUTED",
            value: "102",
        },
        ..ConvenienceShape::default()
    });
    account
        .mark_replied(ObjectId("m-1".into()))
        .await
        .expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!(
            "set_extended_property:{:?}:PR_LAST_VERB_EXECUTED:Some(\"102\")",
            target()
        )]
    );
}

#[tokio::test]
async fn mark_replied_with_no_shape_is_unsupported() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let err = account
        .mark_replied(ObjectId("m-1".into()))
        .await
        .expect_err("err");
    assert_unsupported(&err, AccountOperation::MarkReplied);
}

#[tokio::test]
async fn mark_forwarded_paths_mirror_replied_with_forwarded_values() {
    let keyword_account = RecorderAccount::with_conveniences(ConvenienceShape {
        forwarded: bifrost_types::ForwardedFlagShape::Keyword("$forwarded"),
        ..ConvenienceShape::default()
    });
    keyword_account
        .mark_forwarded(ObjectId("m-1".into()))
        .await
        .expect("ok");
    assert_eq!(
        keyword_account.calls(),
        vec![format!("set_keyword:{:?}:$forwarded:true", target())]
    );

    let disabled = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let err = disabled
        .mark_forwarded(ObjectId("m-1".into()))
        .await
        .expect_err("err");
    assert_unsupported(&err, AccountOperation::MarkForwarded);

    let ext_account = RecorderAccount::with_conveniences(ConvenienceShape {
        forwarded: bifrost_types::ForwardedFlagShape::ExtendedProperty {
            name: "PR_LAST_VERB_EXECUTED",
            value: "104",
        },
        ..ConvenienceShape::default()
    });
    ext_account
        .mark_forwarded(ObjectId("m-1".into()))
        .await
        .expect("ok");
    assert_eq!(
        ext_account.calls(),
        vec![format!(
            "set_extended_property:{:?}:PR_LAST_VERB_EXECUTED:Some(\"104\")",
            target()
        )]
    );
}

#[tokio::test]
async fn mark_mdn_sent_flips_the_mdnsent_keyword_or_refuses() {
    let keyword_account = RecorderAccount::with_conveniences(ConvenienceShape {
        mdn_sent_keyword: Some("$MDNSent"),
        ..ConvenienceShape::default()
    });
    keyword_account
        .mark_mdn_sent(ObjectId("m-1".into()))
        .await
        .expect("ok");
    assert_eq!(
        keyword_account.calls(),
        vec![format!("set_keyword:{:?}:$MDNSent:true", target())]
    );

    let disabled = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let err = disabled
        .mark_mdn_sent(ObjectId("m-1".into()))
        .await
        .expect_err("err");
    assert_unsupported(&err, AccountOperation::MarkMdnSent);
}

// ---------- apply_label / remove_label provenance matrix ----------

#[tokio::test]
async fn gmail_label_dispatches_to_label_membership_with_engine_id() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        label: LabelShape::LabelMembership,
        ..ConvenienceShape::default()
    });
    let l = label(
        ProtocolKind::Gmail,
        ContainerKind::Label,
        "Label_42",
        "Label_42_native",
    );
    account.apply_label(target(), l.clone()).await.expect("ok");
    account.remove_label(target(), l).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![
            // Gmail flips membership by the ENGINE id, not the native.
            format!("set_label_membership:{:?}:Label_42:true", target()),
            format!("set_label_membership:{:?}:Label_42:false", target()),
        ]
    );
}

#[tokio::test]
async fn graph_label_and_folder_both_dispatch_to_category_with_native_id() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        label: LabelShape::Category,
        folder: LabelShape::Category,
        ..ConvenienceShape::default()
    });
    let as_label = label(
        ProtocolKind::Graph,
        ContainerKind::Label,
        "cat-1",
        "Orange category",
    );
    let as_folder = label(
        ProtocolKind::Graph,
        ContainerKind::Folder,
        "cat-2",
        "Blue category",
    );
    account.apply_label(target(), as_label).await.expect("ok");
    account.apply_label(target(), as_folder).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![
            format!("set_category:{:?}:Orange category:true", target()),
            format!("set_category:{:?}:Blue category:true", target()),
        ]
    );
}

#[tokio::test]
async fn keyword_protocol_label_dispatches_to_set_keyword_with_native() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        label: LabelShape::Keyword,
        ..ConvenienceShape::default()
    });
    let l = label(
        ProtocolKind::Jmap,
        ContainerKind::Label,
        "kw-1",
        "$important",
    );
    account.apply_label(target(), l).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!("set_keyword:{:?}:$important:true", target())]
    );
}

#[tokio::test]
async fn folder_label_applies_via_container_membership() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        folder: LabelShape::ContainerMembership,
        ..ConvenienceShape::default()
    });
    let l = label(
        ProtocolKind::Imap,
        ContainerKind::Folder,
        "Archive",
        "Archive",
    );
    account.apply_label(target(), l.clone()).await.expect("ok");
    account.remove_label(target(), l).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![
            format!("add_to_container:{:?}:Archive", target()),
            format!("remove_from_container:{:?}:Archive", target()),
        ]
    );
}

// ---------- misc conveniences and defaults ----------

#[tokio::test]
async fn set_read_is_an_alias_for_set_is_read() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    account.set_read(target(), true).await.expect("ok");
    assert_eq!(
        account.calls(),
        vec![format!("set_is_read:{:?}:true", target())]
    );
}

#[tokio::test]
async fn multi_call_conveniences_default_to_unsupported() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let err = account
        .move_thread(ThreadId("t-1".into()), ContainerId("c".into()), None)
        .await
        .expect_err("move_thread default");
    assert_unsupported(&err, AccountOperation::MoveThread);

    let err = account
        .delete_thread(ThreadId("t-1".into()), None)
        .await
        .expect_err("delete_thread default");
    assert_unsupported(&err, AccountOperation::DeleteThread);

    let err = account
        .send_raw_message(Bytes::from_static(b"MIME-Version: 1.0\r\n"), None)
        .await
        .expect_err("send_raw_message default");
    assert_unsupported(&err, AccountOperation::Send);
    assert!(account.calls().is_empty());
}

#[tokio::test]
async fn contact_autocomplete_threads_the_limit_and_unwraps_the_page() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let items = account
        .contact_autocomplete("ann".into(), 7)
        .await
        .expect("ok");
    assert!(items.is_empty());
    assert_eq!(
        account.calls(),
        vec!["contact_search:ann:Some(7)".to_string()]
    );
}

#[tokio::test]
async fn event_autocomplete_threads_the_limit_and_unwraps_the_page() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    let items = account
        .event_autocomplete("standup".into(), 3)
        .await
        .expect("ok");
    assert!(items.is_empty());
    assert_eq!(
        account.calls(),
        vec!["event_search:standup:Some(3)".to_string()]
    );
}

#[tokio::test]
async fn default_partition_stream_serves_full_and_rejects_the_rest() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());

    // Full delegates to inventory_stream.
    let events: Vec<_> = account
        .inventory_partition_stream(CursorScope::Account, InventoryPartition::Full)
        .collect()
        .await;
    assert!(matches!(
        events.as_slice(),
        [InventoryEvent::Done(completion)]
            if completion.checkpoint == bifrost_types::PageCheckpoint::None
    ));
    assert_eq!(account.calls(), vec!["inventory_stream".to_string()]);

    // A partition shape the account never advertised terminates with
    // Unsupported(SyncInventory) and closes without a contradictory Done.
    let events: Vec<_> = account
        .inventory_partition_stream(
            CursorScope::Account,
            InventoryPartition::Page(
                bifrost_types::PageWindow::new(0, 100).expect("ordered window"),
            ),
        )
        .collect()
        .await;
    assert_eq!(events.len(), 1);
    let InventoryEvent::Terminated(err) = &events[0] else {
        panic!("expected Terminated first, got {:?}", events[0]);
    };
    assert_unsupported(err, AccountOperation::SyncInventory);
}

#[tokio::test]
async fn convenience_values_come_from_the_declaration_on_dyn_account() {
    let recorder = RecorderAccount::with_conveniences(ConvenienceShape {
        starred: StarredFlagShape::LabelMembership("custom-star"),
        replied: bifrost_types::RepliedFlagShape::ExtendedProperty {
            name: "custom-reply",
            value: "reply-value",
        },
        forwarded: bifrost_types::ForwardedFlagShape::ExtendedProperty {
            name: "custom-forward",
            value: "forward-value",
        },
        mdn_sent_keyword: Some("custom-mdn"),
        ..ConvenienceShape::default()
    });
    let account: &dyn Account = &recorder;
    account.set_starred(target(), true).await.expect("starred");
    account
        .mark_replied(ObjectId("m-1".into()))
        .await
        .expect("replied");
    account
        .mark_forwarded(ObjectId("m-1".into()))
        .await
        .expect("forwarded");
    account
        .mark_mdn_sent(ObjectId("m-1".into()))
        .await
        .expect("mdn");
    assert_eq!(
        recorder.calls(),
        vec![
            format!("set_label_membership:{:?}:custom-star:true", target()),
            format!(
                "set_extended_property:{:?}:custom-reply:Some(\"reply-value\")",
                target()
            ),
            format!(
                "set_extended_property:{:?}:custom-forward:Some(\"forward-value\")",
                target()
            ),
            format!("set_keyword:{:?}:custom-mdn:true", target()),
        ]
    );
    let keyword = RecorderAccount::with_conveniences(ConvenienceShape {
        starred: StarredFlagShape::Keyword("custom-star-keyword"),
        replied: bifrost_types::RepliedFlagShape::Keyword("custom-replied"),
        forwarded: bifrost_types::ForwardedFlagShape::Keyword("custom-forwarded"),
        ..ConvenienceShape::default()
    });
    keyword
        .set_starred(target(), false)
        .await
        .expect("keyword star");
    keyword
        .mark_replied(ObjectId("m-1".into()))
        .await
        .expect("keyword reply");
    keyword
        .mark_forwarded(ObjectId("m-1".into()))
        .await
        .expect("keyword forward");
    assert_eq!(
        keyword.calls(),
        vec![
            format!("set_keyword:{:?}:custom-star-keyword:false", target()),
            format!("set_keyword:{:?}:custom-replied:true", target()),
            format!("set_keyword:{:?}:custom-forwarded:true", target()),
        ]
    );
    let category = RecorderAccount::with_conveniences(ConvenienceShape {
        starred: StarredFlagShape::Category("custom-star-category"),
        ..ConvenienceShape::default()
    });
    category
        .set_starred(target(), true)
        .await
        .expect("category star");
    assert_eq!(
        category.calls(),
        vec![format!(
            "set_category:{:?}:custom-star-category:true",
            target()
        ),]
    );
}

#[tokio::test]
async fn label_dispatch_uses_shape_even_when_provenance_names_another_protocol() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape {
        label: LabelShape::Category,
        ..ConvenienceShape::default()
    });
    let l = label(
        ProtocolKind::Gmail,
        ContainerKind::Label,
        "engine-id",
        "native-category",
    );
    account
        .apply_label(target(), l.clone())
        .await
        .expect("apply");
    account.remove_label(target(), l).await.expect("remove");
    assert_eq!(
        account.calls(),
        vec![
            format!("set_category:{:?}:native-category:true", target()),
            format!("set_category:{:?}:native-category:false", target()),
        ]
    );
}

#[tokio::test]
async fn undeclared_label_shapes_refuse_without_a_primitive_call() {
    let account = RecorderAccount::with_conveniences(ConvenienceShape::default());
    for kind in [ContainerKind::Label, ContainerKind::Folder] {
        let l = label(ProtocolKind::Jmap, kind, "engine-id", "native");
        let error = account
            .apply_label(target(), l.clone())
            .await
            .expect_err("unsupported");
        assert_unsupported(&error, AccountOperation::SetLabelMembership);
        let error = account
            .remove_label(target(), l)
            .await
            .expect_err("unsupported");
        assert_unsupported(&error, AccountOperation::SetLabelMembership);
    }
    assert!(account.calls().is_empty());
}
