//! Versioned, pull or SSE projection pages. See PROJECTIONS.md.
use crate::{
    Revision,
    request::{Incoming, QueryRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

const _: () = assert!(crate::APPLY & crate::PROJECTIONS != 0);

pub const VERSION: u32 = 1;
pub const MAX_ROWS: usize = 256;

#[derive(Debug, Deserialize, Serialize)]
#[serde(from = "Incoming<ProjectionOptions>")]
pub struct Request {
    #[serde(flatten)]
    pub call: QueryRequest,
    pub version: u32,
    pub projection_version: u32,
    pub cursor: Option<String>,
    pub limit: Option<usize>,
    #[serde(default)]
    pub live: bool,
}

#[derive(Deserialize)]
struct ProjectionOptions {
    version: u32,
    projection_version: u32,
    cursor: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    live: bool,
}

impl From<Incoming<ProjectionOptions>> for Request {
    fn from(request: Incoming<ProjectionOptions>) -> Self {
        let (call, options) = request.split();
        Self {
            call,
            version: options.version,
            projection_version: options.projection_version,
            cursor: options.cursor,
            limit: options.limit,
            live: options.live,
        }
    }
}

impl Request {
    pub fn page_limit(&self) -> Result<usize, &'static str> {
        let limit = self.limit.unwrap_or(128);
        if self.version == VERSION && (1..=MAX_ROWS).contains(&limit) {
            Ok(limit)
        } else {
            Err("expected projection v1 and limit 1..256")
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Bootstrap,
    Delta,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reset {
    Expired,
    Invalid,
    Scope,
    Retry,
}

/// A replacement object, or null to erase the key. Keep canonical
/// numbers and absent fields intact through the HTTP and SSE encoders.
pub type Change = (String, Option<Box<RawValue>>);

#[derive(Debug, Serialize, Deserialize)]
pub struct Page {
    pub version: u32,
    pub kind: Kind,
    pub base: Option<String>,
    pub cursor: String,
    pub revision: Revision,
    pub history: crate::WatchHistory,
    pub complete: bool,
    pub changes: Vec<Change>,
    pub examined: usize,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Reply {
    Page(Page),
    Reset {
        version: u32,
        kind: &'static str,
        reason: Reset,
    },
}

impl From<Reset> for Reply {
    fn from(reason: Reset) -> Self {
        Self::Reset {
            version: VERSION,
            kind: "reset",
            reason,
        }
    }
}

impl Reply {
    /// Select the response encoding after authorization, masking and page limits.
    pub fn wire(&self) -> impl Serialize + '_ {
        #[derive(Serialize)]
        #[serde(untagged)]
        enum Wire<'a> {
            Standard(&'a Reply),
            Shared {
                version: u32,
                kind: Kind,
                base: &'a Option<String>,
                cursor: &'a str,
                revision: &'a Revision,
                history: &'a crate::WatchHistory,
                complete: bool,
                #[serde(serialize_with = "serialize_keys")]
                keys: &'a [Change],
                shared: &'a RawValue,
                examined: usize,
            },
        }

        fn serialize_keys<S: serde::Serializer>(
            changes: &[Change],
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(changes.iter().map(|(key, _)| key))
        }

        if let Self::Page(page) = self
            && page.kind == Kind::Bootstrap
            && let [(_, Some(first)), rest @ ..] = &page.changes[..]
            && !rest.is_empty()
            && first.get().len() <= 1024
            && first.get().starts_with('{')
            && rest
                .iter()
                .all(|(_, row)| row.as_deref().is_some_and(|r| r.get() == first.get()))
        {
            return Wire::Shared {
                version: page.version,
                kind: page.kind,
                base: &page.base,
                cursor: &page.cursor,
                revision: &page.revision,
                history: &page.history,
                complete: page.complete,
                keys: &page.changes,
                shared: first,
                examined: page.examined,
            };
        }
        Wire::Standard(self)
    }
}
