//! Typed payload violations carried by a local `Unsupported` refusal.
//!
//! A write door that cannot store part of a payload refuses the whole write
//! before any I/O, so nothing is acknowledged that was not written. The
//! refusal names every part it could not store, so a consumer (a copy flow
//! moving a card between providers, say) can show the user what the
//! destination cannot hold and resubmit an edited payload, instead of parsing
//! diagnostic prose or learning one defect per failed save.

/// A payload field a violation is about. Names the field of the submitted
/// request struct (`ContactCreate` / `ContactPatch`), not a provider wire
/// property.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum PayloadField {
    PhotoUrl,
    Photo,
    ExpectedVersion,
    Emails,
    Phones,
    Organizations,
    Addresses,
}

/// A single-valued destination slot several submitted values competed for.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum ContactSlot {
    MobilePhone,
    HomeAddress,
    BusinessAddress,
    OtherAddress,
}

/// What the destination cannot do with the field.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum FieldConstraint {
    /// The provider has no carrier for this field at all: neither a set nor a
    /// clear can be written.
    Unwritable,
    /// The field can be set but not cleared.
    ClearUnsupported,
    /// The value must be of this media type.
    MediaType(&'static str),
    /// The value must not exceed this many bytes.
    MaxBytes(u64),
    /// More values than the destination holds. `slot` names the
    /// single-valued slot when the limit is per slot rather than per field;
    /// `indices` on the violation are the competing values.
    MaxItems { slot: Option<ContactSlot>, max: u32 },
    /// The item's label (`kind`) has no carrier on the destination, and
    /// storing it under another label would change what the value means.
    LabelUnsupported,
    /// The item asks to be primary and the destination has no carrier for a
    /// primary preference.
    PrimaryUnsupported,
    /// The item's free-text `formatted` form has no carrier on the
    /// destination.
    FormattedUnsupported,
    /// The field cannot be written in the same request as the named field.
    /// This states an incompatibility; it does not license dropping either
    /// field to make the request pass.
    ExclusiveWith(PayloadField),
}

/// One locally detected reason the destination cannot store the payload.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct FieldViolation {
    pub field: PayloadField,
    /// Positions in the submitted collection, before any provider bucketing.
    /// Empty for a scalar field.
    pub indices: Vec<usize>,
    pub constraint: FieldConstraint,
}

impl FieldViolation {
    /// A violation on a scalar field, or on a collection as a whole.
    #[must_use]
    pub fn field(field: PayloadField, constraint: FieldConstraint) -> Self {
        Self {
            field,
            indices: Vec::new(),
            constraint,
        }
    }

    /// A violation on specific items of a collection field.
    #[must_use]
    pub fn items(field: PayloadField, indices: Vec<usize>, constraint: FieldConstraint) -> Self {
        Self {
            field,
            indices,
            constraint,
        }
    }
}
