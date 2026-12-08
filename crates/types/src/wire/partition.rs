//! Stable inventory checkpoint key codec. Completion markers belong to the engine.

use crate::Partition;

/// Durable inventory partition key. Unknown rows retain their original bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InventoryKey {
    Full,
    Time {
        from: Option<i64>,
        to: Option<i64>,
    },
    Uid {
        view: crate::ImapMessageView,
        uid_validity: u32,
        from: u64,
        to: u64,
    },
    Page {
        from: u32,
        to: u32,
    },
    Opaque(Partition),
}

impl InventoryKey {
    #[must_use]
    pub fn decode(partition: &Partition) -> Self {
        let Ok(text) = std::str::from_utf8(&partition.0) else {
            return Self::Opaque(partition.clone());
        };
        if text == "full" {
            return Self::Full;
        }
        if let Some(rest) = text.strip_prefix("uid:") {
            let parts: Vec<_> = rest.split(':').collect();
            if let [view, epoch, from, to] = parts.as_slice()
                && let Some(view) = view
                    .strip_prefix('v')
                    .and_then(|code| code.parse::<u8>().ok())
                    .and_then(crate::ImapMessageView::from_code)
                && let (Ok(uid_validity), Ok(from), Ok(to)) =
                    (epoch.parse(), from.parse(), to.parse())
                && crate::UidWindow::new(view, uid_validity, from, to).is_some()
            {
                return Self::Uid {
                    view,
                    uid_validity,
                    from,
                    to,
                };
            }
            // Older keys carry no epoch, or a UIDVALIDITY without the message
            // view. Neither can safely resume a UID window: a view may show a
            // different message set under the same UIDVALIDITY.
            return Self::Opaque(partition.clone());
        }
        if let Some((kind, rest)) = text.split_once(':')
            && let Some((from, to)) = rest.split_once(':')
        {
            match kind {
                "page" => {
                    if let (Ok(from), Ok(to)) = (from.parse(), to.parse())
                        && crate::PageWindow::new(from, to).is_some()
                    {
                        return Self::Page { from, to };
                    }
                }
                "time" => {
                    let parse = |s: &str| {
                        if s.is_empty() {
                            Some(None)
                        } else {
                            s.parse::<i64>().ok().map(Some)
                        }
                    };
                    if let (Some(from), Some(to)) = (parse(from), parse(to))
                        && crate::TimeWindow::new(from, to).is_some()
                    {
                        return Self::Time { from, to };
                    }
                }
                _ => {}
            }
        }
        Self::Opaque(partition.clone())
    }

    #[must_use]
    pub fn encode(&self) -> Partition {
        let text = match self {
            Self::Full => "full".to_owned(),
            Self::Time { from, to } => {
                format!("time:{}:{}", optional_i64(*from), optional_i64(*to))
            }
            Self::Uid {
                view,
                uid_validity,
                from,
                to,
            } => format!("uid:v{}:{uid_validity}:{from}:{to}", view.code()),
            Self::Page { from, to } => format!("page:{from}:{to}"),
            Self::Opaque(partition) => return partition.clone(),
        };
        Partition(text.into_bytes())
    }
}

fn optional_i64(value: Option<i64>) -> String {
    value.map(|v| v.to_string()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::InventoryKey;
    use crate::{ImapMessageView, InventoryPartition, Partition, UidWindow};

    #[test]
    fn a_uid_key_round_trips_its_view() {
        for view in [
            ImapMessageView::Legacy,
            ImapMessageView::Rev2,
            ImapMessageView::Accept,
        ] {
            let window = UidWindow::new(view, 7, 1, 501).unwrap();
            let key = InventoryPartition::Uid(window).durable_key();
            assert_eq!(key.0, format!("uid:v{}:7:1:501", view.code()).into_bytes());
            assert_eq!(
                InventoryKey::decode(&key),
                InventoryKey::Uid {
                    view,
                    uid_validity: 7,
                    from: 1,
                    to: 501,
                }
            );
        }
    }

    /// A key written before the view was recorded names a window of unknown
    /// view and must not resume as one.
    #[test]
    fn a_viewless_or_unknown_view_uid_key_is_opaque() {
        for raw in [
            "uid:7:1:501",
            "uid:v9:7:1:501",
            "uid:v:7:1:501",
            "uid:1:501",
        ] {
            let key = Partition(raw.as_bytes().to_vec());
            assert_eq!(InventoryKey::decode(&key), InventoryKey::Opaque(key));
        }
    }
}
