use crate::core::get::GetObject;
use crate::email::EmailId;

use super::Thread;

impl Thread {
    pub(crate) fn id(&self) -> &super::ThreadId {
        &self.id
    }

    pub(crate) fn email_ids(&self) -> Option<&[EmailId]> {
        self.email_ids.as_deref()
    }
}

impl GetObject for Thread {
    type GetArguments = ();
}
