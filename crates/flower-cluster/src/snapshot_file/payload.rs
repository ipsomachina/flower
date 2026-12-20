//! JSON decoding for a Raft install. Serde hands the engine the byte
//! array as a reader, so even one large database can be installed from
//! the image without collecting its payload or writing another file.

use std::fmt;
use std::io::{self, Read};

use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::{FileHeader, SyncDbMeta, ViewsError, read_views};

/// Stream a verified image's payloads in file order. The first pass has
/// already checked the metadata even if a view names its payload first.
pub(crate) fn for_each_payload<R: Read, E>(
    reader: R,
    header: &FileHeader,
    mut install: impl FnMut(&SyncDbMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<(), ViewsError<E>> {
    let mut failed = None;
    let mut consume = |meta: &SyncDbMeta, view: &mut dyn Read| {
        install(meta, view).map_err(|error| {
            failed = Some(error);
            "snapshot view refused"
        })
    };
    let decoded = read_views(
        reader,
        Payloads {
            metas: &header.dbs,
            consume: &mut consume,
        },
    );
    match failed {
        Some(error) => Err(ViewsError::Install(error)),
        None => decoded.map_err(ViewsError::Decode),
    }
}

/// The engine verifies each streamed payload against its first-pass header.
type Consume<'a> = &'a mut dyn FnMut(&SyncDbMeta, &mut dyn Read) -> Result<(), &'static str>;

struct Payloads<'a> {
    metas: &'a [SyncDbMeta],
    consume: Consume<'a>,
}

struct View<'a> {
    meta: &'a SyncDbMeta,
    consume: Consume<'a>,
}

struct Payload<'a>(View<'a>);

impl<'de> DeserializeSeed<'de> for Payloads<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Payloads<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("database views")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut views: A) -> Result<(), A::Error> {
        for meta in self.metas {
            let view = View {
                meta,
                consume: self.consume,
            };
            if views.next_element_seed(view)?.is_none() {
                return Err(de::Error::custom("missing snapshot view"));
            }
        }
        if views.next_element::<IgnoredAny>()?.is_some() {
            return Err(de::Error::custom("unexpected snapshot view"));
        }
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for View<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for View<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a database view")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let expected = self.meta;
        let mut payload = Some(Payload(self));
        let mut seen_meta = false;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "meta" => {
                    let meta = map.next_value::<SyncDbMeta>()?;
                    if seen_meta || &meta != expected {
                        return Err(de::Error::custom(
                            "snapshot views changed under the install",
                        ));
                    }
                    seen_meta = true;
                }
                "payload" => map.next_value_seed(
                    payload
                        .take()
                        .ok_or_else(|| de::Error::duplicate_field("payload"))?,
                )?,
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        if !seen_meta {
            return Err(de::Error::missing_field("meta"));
        }
        if payload.is_some() {
            return Err(de::Error::missing_field("payload"));
        }
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for Payload<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Payload<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a snapshot byte array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        (self.0.consume)(self.0.meta, &mut PayloadReader(seq)).map_err(de::Error::custom)
    }
}

/// Read the JSON byte array directly into the engine's row buffers.
struct PayloadReader<A>(A);

impl<'de, A: SeqAccess<'de>> Read for PayloadReader<A> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        for (i, byte) in buf.iter_mut().enumerate() {
            let Some(value) = self
                .0
                .next_element::<u8>()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?
            else {
                return Ok(i);
            };
            *byte = value;
        }
        Ok(buf.len())
    }
}
