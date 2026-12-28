//! SQL pagination request fields, shared by HTTP calls and page watches.
use serde::{Deserialize, Serialize};

const _: () = assert!(crate::APPLY & crate::RANKS != 0);

pub const MAX_PAGE_SIZE: u32 = 256;
pub const MAX_PAGE_BYTES: usize = 256 * 1024;
pub const MAX_CURSOR_BYTES: usize = 16 * 1024;
/// The largest page number that browser and native callers represent identically.
pub const MAX_PAGE_NUMBER: u64 = (1 << 53) - 1;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
// These numbers are included in authenticated cursor bindings.
#[repr(u8)]
#[serde(rename_all = "snake_case")]
pub enum PageMode {
    Moving = 0,
    Export = 1,
    Numbered = 2,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PageFields {
    pub mode: PageMode,
    pub page_size: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl PageFields {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(1..=MAX_PAGE_SIZE).contains(&self.page_size) {
            return Err("page_size must be between 1 and 256");
        }
        match self.mode {
            PageMode::Numbered
                if self
                    .page
                    .is_none_or(|n| !(1..=MAX_PAGE_NUMBER).contains(&n))
                    || self.cursor.is_some() =>
            {
                Err("numbered pages require a positive safe page number and no cursor")
            }
            PageMode::Moving | PageMode::Export if self.page.is_some() => {
                Err("sequential pages do not accept a page number")
            }
            _ if self
                .cursor
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > MAX_CURSOR_BYTES) =>
            {
                Err("invalid cursor length")
            }
            _ => Ok(()),
        }
    }
}
