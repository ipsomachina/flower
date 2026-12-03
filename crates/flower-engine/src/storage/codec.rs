//! Stored value codecs.
//!
//! Record values contain raw or LZ4-compressed canonical JSON. Derived outcomes, dependent edge
//! lists, code artifacts and meta scalars use the small binary codecs below.
//! Receipt values stay opaque bytes until the retry machinery defines their
//! result/fingerprint/floor layout.

use crate::error::{Error, Result};

/// Derived-outcome value tag: successful value, canonical JSON.
pub const OUTCOME_VALUE: u8 = 0x00;
/// Derived-outcome value tag: computation error, canonical JSON
/// `{"code","message","details"}`.
pub const OUTCOME_ERROR: u8 = 0x01;
/// Derived-outcome value tag: invalidated where re-evaluation cannot run
/// (replicated applies, activations); no payload, the pin survives.
pub const OUTCOME_INVALID: u8 = 0x02;
/// Derived-outcome flags bit: the root is pinned and never evicted.
pub const PINNED_FLAG: u8 = 0x01;
/// Outcome time tag: read no clock.
const TIME_ALWAYS: u8 = 0x00;
/// Outcome time tag: changes at a declared instant.
const TIME_BETWEEN: u8 = 0x01;
/// Outcome time tag: polled the clock.
const TIME_AT: u8 = 0x02;

/// Pack canonical JSON record bytes with lz4.
pub fn pack_value(json: &[u8]) -> Vec<u8> {
    lz4_flex::compress_prepend_size(json)
}

/// The published v8/v9 envelope, followed by a big-endian revision and v7 frame.
const OLD_STAMPED: [u8; 4] = [0xff; 4];
/// A v7 frame declaring zero output cannot start its block with eight or more
/// literal bytes. Every escaped compact header has its high bit set.
const ESCAPE: [u8; 4] = [0; 4];
const COMPACT: u8 = 0x80;
const COMPRESSED: u8 = 0x40;
const DIRECT: u8 = 56;
const STAMP_BIAS: u64 = 0x8080_8080_8080_8080;
const LZ4_MAX_RATIO: usize = 256;

pub(crate) const MIN_V7_MAX_FRAME: u64 = 4 + (u32::MAX as u64).div_ceil(LZ4_MAX_RATIO as u64);

pub(crate) fn needs_v7_normalization(bytes: &[u8]) -> bool {
    bytes.starts_with(&OLD_STAMPED)
}

/// Maximum-output v7 blocks have no dictionary: the first token must emit at
/// least one literal before its first match. A shorter frame cannot be v7.
pub(crate) fn could_be_v7_max(bytes: &[u8]) -> bool {
    (bytes.len() as u64) >= MIN_V7_MAX_FRAME && needs_v7_normalization(bytes) && bytes[4] >= 0x10
}

/// Ranked and guarded previews both used format 8. Their only overlapping
/// prefix is a maximum-length plain row vs a positive fixed stamp. In the
/// absence of an activation key, a stamp beyond the database revision cannot
/// have been issued. A genuinely ambiguous unlabelled image must go through
/// its producer's later, distinct file contract before crossing this boundary.
pub(crate) fn shared_v8_is_plain(bytes: &[u8], revision: u64, activated: bool) -> Result<bool> {
    if activated {
        return Ok(false);
    }
    if let Ok(frame) = record_frame(bytes)
        && frame.revision <= revision
        // Every nonterminal LZ4 sequence produces at least four match bytes;
        // literals and length extensions use at most two input bytes per
        // output byte plus the terminal token.
        && frame.payload.len() <= frame.size().saturating_mul(2).saturating_add(1)
    {
        return Err(Error::corrupt(
            "ambiguous format 8 record; restore with its producer, open the resulting ranked state22295/value8 or guarded value9/10 file with this build, then export a format 11 snapshot",
        ));
    }
    Ok(true)
}

/// Write a positive revision in the control byte, or append its minimal LE
/// representation.
fn stamp_header(header: &mut [u8; 14], revision: u64) -> usize {
    if (1..=u64::from(DIRECT)).contains(&revision) {
        header[0] = COMPACT | ((revision - 1) as u8);
        return 1;
    }
    let width = ((64 - revision.leading_zeros()).div_ceil(8) as usize).max(1);
    header[0] = COMPACT | (DIRECT + width as u8 - 1);
    // Zero high/low bytes are common in counters. Bias them out of the range
    // of plausible short LZ4 lengths in the first four stored bytes.
    header[1..=width].copy_from_slice(&(revision ^ STAMP_BIAS).to_le_bytes()[..width]);
    1 + width
}

fn write_size(mut size: u32, mut out: &mut [u8]) -> usize {
    let mut width = 1;
    while size >= 128 {
        out[0] = (size as u8) | 0x80;
        out = &mut out[1..];
        size >>= 7;
        width += 1;
    }
    out[0] = size as u8;
    width
}

fn read_size(bytes: &[u8]) -> Result<(usize, &[u8])> {
    let mut size = 0u32;
    for (i, &b) in bytes.iter().take(5).enumerate() {
        if i == 4 && b > 15 {
            break;
        }
        size |= u32::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            if i != 0 && b == 0 {
                break;
            }
            return Ok((size as usize, &bytes[i + 1..]));
        }
    }
    Err(Error::corrupt("invalid compact record length"))
}

/// A legacy LZ4 match-length byte adds at most 255 output bytes. Use this
/// necessary bound without inspecting or decompressing the block.
fn plausible_legacy(size: u32, block_len: usize) -> bool {
    size as usize <= block_len.saturating_mul(LZ4_MAX_RATIO)
}

fn needs_escape(header: &[u8], payload: &[u8]) -> bool {
    let total = header.len() + payload.len();
    if total < 4 {
        return false;
    }
    let mut prefix = [0; 4];
    let take = header.len().min(4);
    prefix[..take].copy_from_slice(&header[..take]);
    prefix[take..].copy_from_slice(&payload[..4 - take]);
    prefix == OLD_STAMPED || plausible_legacy(u32::from_le_bytes(prefix), total - 4)
}

// If the ordinary prefix resembles a v7 size, try the complement of the
// extended stamp bytes. The control high bit identifies this alternate
// spelling. With at least three stamp bytes, one candidate has its top u32
// bit set, excluding v7 for every block smaller than 8 MiB.
fn select_prefix(header: &mut [u8], stamp_len: usize, payload: &[u8]) -> bool {
    if !needs_escape(header, payload) {
        return false;
    }
    if stamp_len > 1 {
        header[0] ^= COMPACT;
        for byte in &mut header[1..stamp_len] {
            *byte = !*byte;
        }
        if !needs_escape(header, payload) {
            return false;
        }
        // Escaped frames always carry the ordinary, high-bit control.
        header[0] ^= COMPACT;
        for byte in &mut header[1..stamp_len] {
            *byte = !*byte;
        }
    }
    true
}

fn write_raw(out: &mut Vec<u8>, header: &[u8], json: &[u8], escaped: bool) {
    out.clear();
    if escaped {
        out.extend_from_slice(&ESCAPE);
    }
    out.extend_from_slice(header);
    out.extend_from_slice(json);
}

pub(crate) fn pack_record(json: &[u8], revision: u64) -> Result<Vec<u8>> {
    let size = u32::try_from(json.len()).map_err(|_| Error::corrupt("record too large"))?;
    if revision == 0 {
        return Err(Error::corrupt("invalid record revision zero"));
    }
    let mut header = [0; 14]; // control, up to 8 stamp bytes and 5 size bytes
    let stamp_len = stamp_header(&mut header, revision);
    let mut raw_header = header;
    let raw_escape = select_prefix(&mut raw_header[..stamp_len], stamp_len, json);
    let raw_len = stamp_len + json.len() + usize::from(raw_escape) * ESCAPE.len();
    // Below 13 bytes lz4_flex emits literals only. An unescaped raw frame
    // always wins. An escaped raw frame can still lose to an unescaped block.
    if json.len() < 13 && !raw_escape {
        let mut out = Vec::with_capacity(raw_len);
        write_raw(&mut out, &raw_header[..stamp_len], json, false);
        return Ok(out);
    }

    header[0] |= COMPRESSED;
    let header_len = stamp_len + write_size(size, &mut header[stamp_len..]);
    let mut out = vec![0; header_len + lz4_flex::block::get_maximum_output_size(json.len())];
    out[..header_len].copy_from_slice(&header[..header_len]);
    let used = lz4_flex::block::compress_into(json, &mut out[header_len..])
        .map_err(|_| Error::corrupt("record compression failed"))?;
    out.truncate(header_len + used);
    let (compressed_header, block) = out.split_at_mut(header_len);
    let escaped = select_prefix(compressed_header, stamp_len, block);
    let compact_header_len = header_len + usize::from(escaped) * ESCAPE.len();
    let fixed_header_len = 16;
    if raw_len <= used + compact_header_len.min(fixed_header_len) {
        write_raw(&mut out, &raw_header[..stamp_len], json, raw_escape);
    } else if fixed_header_len < compact_header_len {
        // With a wide length and revision, escaping can cost more than the
        // earlier fixed frame. Reuse its representation and the same LZ4 block.
        let len = out.len();
        out.resize(fixed_header_len + used, 0);
        out.copy_within(header_len..len, fixed_header_len);
        out[..4].copy_from_slice(&OLD_STAMPED);
        out[4..12].copy_from_slice(&revision.to_be_bytes());
        out[12..16].copy_from_slice(&size.to_le_bytes());
    } else if escaped {
        let len = out.len();
        out.resize(len + ESCAPE.len(), 0);
        out.copy_within(..len, ESCAPE.len());
        out[..4].copy_from_slice(&ESCAPE);
    }
    Ok(out)
}

// A v7 block with one byte of output can only hold a terminal literal:
// a token and that byte. With a block large enough to produce u32::MAX,
// this prefix is free. Replacing just four bytes preserves even a historical
// value at redb's physical size limit.
const NORMALIZED_V7: [u8; 4] = 1u32.to_le_bytes();

/// A genuine v7 block with u32::MAX output has the v8 stamp prefix. The
/// trusted source format identifies it at import/upgrade. Preserve its LZ4
/// bytes and zero stamp; all other historical values stay byte-for-byte intact.
pub(crate) fn normalize_v7_record(bytes: &mut [u8]) -> Result<()> {
    if !needs_v7_normalization(bytes) {
        return Ok(());
    }
    if (bytes.len() as u64) < MIN_V7_MAX_FRAME {
        return Err(Error::corrupt("record lz4 size prefix exceeds its payload"));
    }
    bytes[..4].copy_from_slice(&NORMALIZED_V7);
    Ok(())
}

/// Recover the original physical v7 representation for moves whose durable
/// sealed/in-progress digests were computed before the file upgrade.
pub(crate) fn original_v7_parts(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    if (bytes.len() as u64) < MIN_V7_MAX_FRAME {
        return None;
    }
    bytes
        .strip_prefix(&NORMALIZED_V7)
        .map(|block| (OLD_STAMPED.as_slice(), block))
}

pub(crate) struct RecordFrame<'a> {
    pub(crate) revision: u64,
    payload: &'a [u8],
    lz4_size: Option<usize>,
}

impl RecordFrame<'_> {
    pub(crate) fn size(&self) -> usize {
        self.lz4_size.unwrap_or(self.payload.len())
    }

    pub(crate) fn unpack(&self) -> Result<Vec<u8>> {
        let Some(size) = self.lz4_size else {
            return Ok(self.payload.to_vec());
        };
        let value = lz4_flex::decompress(self.payload, size)
            .map_err(|error| Error::corrupt(format!("record lz4 payload rejected: {error}")))?;
        if value.len() != size {
            return Err(Error::corrupt("record lz4 payload size mismatch"));
        }
        Ok(value)
    }
}

fn lz4_frame(revision: u64, size: usize, payload: &[u8]) -> Result<RecordFrame<'_>> {
    if size > payload.len().saturating_mul(LZ4_MAX_RATIO) {
        return Err(Error::corrupt("record lz4 size prefix exceeds its payload"));
    }
    Ok(RecordFrame {
        revision,
        payload,
        lz4_size: Some(size),
    })
}

fn compact_frame(bytes: &[u8]) -> Result<RecordFrame<'_>> {
    let (&control, mut payload) = bytes
        .split_first()
        .ok_or_else(|| Error::corrupt("missing compact record"))?;
    let code = control & 0x3f;
    let alternate = control & COMPACT == 0;
    if alternate && code < DIRECT {
        return Err(Error::corrupt("unknown record header"));
    }
    let revision = if code < DIRECT {
        u64::from(code) + 1
    } else {
        let width = usize::from(code - DIRECT) + 1;
        let (encoded, rest) = payload
            .split_at_checked(width)
            .ok_or_else(|| Error::corrupt("truncated record revision"))?;
        let bias = if alternate { !STAMP_BIAS } else { STAMP_BIAS };
        let mut word = bias.to_le_bytes();
        word[..width].copy_from_slice(encoded);
        let value = u64::from_le_bytes(word) ^ bias;
        if (width > 1 && encoded[width - 1] == bias as u8) || value <= u64::from(DIRECT) {
            return Err(Error::corrupt("noncanonical record revision"));
        }
        payload = rest;
        value
    };
    if control & COMPRESSED != 0 {
        let (size, block) = read_size(payload)?;
        return lz4_frame(revision, size, block);
    }
    Ok(RecordFrame {
        revision,
        payload,
        lz4_size: None,
    })
}

/// Inspect a bounded header. No payload walk, allocation, or decompression
/// is needed to compare a version, even for an exceptional historical row.
pub(crate) fn record_frame(bytes: &[u8]) -> Result<RecordFrame<'_>> {
    if let Some((prefix, payload)) = bytes.split_first_chunk::<4>() {
        if prefix == &OLD_STAMPED {
            let (stamp, rest) = payload
                .split_first_chunk::<8>()
                .ok_or_else(|| Error::corrupt("truncated record version"))?;
            let revision = u64::from_be_bytes(*stamp);
            if revision == 0 {
                return Err(Error::corrupt("invalid record revision zero"));
            }
            let (len, block) = rest
                .split_first_chunk::<4>()
                .ok_or_else(|| Error::corrupt("truncated record size"))?;
            return lz4_frame(revision, u32::from_le_bytes(*len) as usize, block);
        }
        let size = u32::from_le_bytes(*prefix);
        if size == 0 && payload.first().is_some_and(|b| b & COMPACT != 0) {
            return compact_frame(payload);
        }
        if plausible_legacy(size, payload.len()) {
            let size = if size == 1 && (bytes.len() as u64) >= MIN_V7_MAX_FRAME {
                u32::MAX
            } else {
                size
            };
            return lz4_frame(0, size as usize, payload);
        }
    }
    compact_frame(bytes)
}

/// Decode a row of any supported storage format to its original bytes.
pub fn unpack_value(packed: &[u8]) -> Result<Vec<u8>> {
    record_frame(packed)?.unpack()
}

/// A stored derived outcome: pin state plus value or computation error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedOutcome {
    /// True when a materialized root pins this outcome.
    pub pinned: bool,
    /// Code identity that computed this outcome. Activation changes the
    /// module's identity, so stale outcomes re-evaluate instead of
    /// serving values from retired code.
    pub code: [u8; crate::storage::keys::HASH_LEN],
    /// When the outcome serves: what its evaluation saw of the clock.
    pub time: OutcomeTime,
    /// Value or error payload, canonical JSON bytes.
    pub body: OutcomeBody,
}

/// When a derived outcome serves, from what its evaluation (and every
/// value it read) saw of the clock. A read at another time evaluates
/// again, keeping the pin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutcomeTime {
    /// Read no clock: serves at any time.
    Always,
    /// Declared (or read a value declaring) that it changes at `until`:
    /// serves from its evaluation's clock `from` until then.
    Between {
        /// The evaluation's clock, in milliseconds.
        from: u64,
        /// The declared instant, in milliseconds.
        until: u64,
    },
    /// Polled the clock (`now()`) at this instant: serves reads at it alone.
    At(u64),
}

impl OutcomeTime {
    /// Whether an outcome with this time serves a read at `now_ms`.
    pub fn serves_at(self, now_ms: u64) -> bool {
        match self {
            OutcomeTime::Always => true,
            OutcomeTime::Between { from, until } => from <= now_ms && now_ms < until,
            OutcomeTime::At(at) => at == now_ms,
        }
    }
}

/// The payload of a derived outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutcomeBody {
    /// Successful value.
    Value(Vec<u8>),
    /// Computation error marker.
    Error(Vec<u8>),
    /// Invalidated without re-evaluation: never served, re-evaluated on
    /// the next read. Only pinned outcomes are kept this way, so the pin
    /// outlives an invalidation that could not refresh the value.
    Invalid,
}

impl DerivedOutcome {
    /// A pinned outcome invalidated without re-evaluation: the next read
    /// re-evaluates it and the pin carries over.
    pub fn invalidated_pin(code: [u8; crate::storage::keys::HASH_LEN]) -> Self {
        DerivedOutcome {
            pinned: true,
            code,
            time: OutcomeTime::Always,
            body: OutcomeBody::Invalid,
        }
    }

    /// Whether the outcome may be served as a cached value at all.
    pub fn servable(&self) -> bool {
        !matches!(self.body, OutcomeBody::Invalid)
    }

    /// Whether the outcome serves a read at `now_ms`.
    pub fn serves_at(&self, now_ms: u64) -> bool {
        self.servable() && self.time.serves_at(now_ms)
    }
}

/// Encode an outcome: flags byte, tag byte, code identity, its time,
/// payload.
pub fn encode_outcome(outcome: &DerivedOutcome) -> Vec<u8> {
    let (tag, payload): (u8, &[u8]) = match &outcome.body {
        OutcomeBody::Value(bytes) => (OUTCOME_VALUE, bytes),
        OutcomeBody::Error(bytes) => (OUTCOME_ERROR, bytes),
        OutcomeBody::Invalid => (OUTCOME_INVALID, &[]),
    };
    let mut encoded = Vec::with_capacity(payload.len() + 19 + outcome.code.len());
    encoded.push(if outcome.pinned { PINNED_FLAG } else { 0x00 });
    encoded.push(tag);
    encoded.extend_from_slice(&outcome.code);
    match outcome.time {
        OutcomeTime::Always => encoded.push(TIME_ALWAYS),
        OutcomeTime::Between { from, until } => {
            encoded.push(TIME_BETWEEN);
            encoded.extend_from_slice(&from.to_be_bytes());
            encoded.extend_from_slice(&until.to_be_bytes());
        }
        OutcomeTime::At(at) => {
            encoded.push(TIME_AT);
            encoded.extend_from_slice(&at.to_be_bytes());
        }
    }
    encoded.extend_from_slice(payload);
    encoded
}

/// Decode an outcome, rejecting unknown flags, tags and truncation.
pub fn decode_outcome(bytes: &[u8]) -> Result<DerivedOutcome> {
    let mut header = 2 + crate::storage::keys::HASH_LEN;
    if bytes.len() < header {
        return Err(Error::corrupt("truncated derived outcome"));
    }
    let flags = bytes[0];
    if flags & !PINNED_FLAG != 0 {
        return Err(Error::corrupt("unknown derived outcome flags"));
    }
    let code: [u8; crate::storage::keys::HASH_LEN] = bytes[2..header]
        .try_into()
        .map_err(|_| Error::corrupt("truncated outcome identity"))?;
    let instant = |at: usize| -> Result<u64> {
        let bytes: [u8; 8] = bytes
            .get(at..at + 8)
            .and_then(|slice| slice.try_into().ok())
            .ok_or_else(|| Error::corrupt("truncated outcome time"))?;
        Ok(u64::from_be_bytes(bytes))
    };
    let tag = *bytes
        .get(header)
        .ok_or_else(|| Error::corrupt("truncated outcome time"))?;
    header += 1;
    let time = match tag {
        TIME_ALWAYS => OutcomeTime::Always,
        TIME_BETWEEN => {
            let time = OutcomeTime::Between {
                from: instant(header)?,
                until: instant(header + 8)?,
            };
            header += 16;
            time
        }
        TIME_AT => {
            let time = OutcomeTime::At(instant(header)?);
            header += 8;
            time
        }
        _ => return Err(Error::corrupt("unknown derived outcome time")),
    };
    let body = match bytes[1] {
        OUTCOME_VALUE => OutcomeBody::Value(bytes[header..].to_vec()),
        OUTCOME_ERROR => OutcomeBody::Error(bytes[header..].to_vec()),
        OUTCOME_INVALID if bytes.len() == header => OutcomeBody::Invalid,
        OUTCOME_INVALID => return Err(Error::corrupt("invalid derived outcome has a payload")),
        _ => return Err(Error::corrupt("unknown derived outcome tag")),
    };
    Ok(DerivedOutcome {
        pinned: flags & PINNED_FLAG != 0,
        code,
        time,
        body,
    })
}

/// Encode a dependent's prior edge list: count plus length-prefixed
/// dependency keys.
pub fn encode_edge_list(edges: &[Vec<u8>]) -> Result<Vec<u8>> {
    let count = u32::try_from(edges.len()).map_err(|_| Error::corrupt("edge list too long"))?;
    let mut encoded = Vec::new();
    encoded.extend_from_slice(&count.to_be_bytes());
    for edge in edges {
        let len = u32::try_from(edge.len()).map_err(|_| Error::corrupt("edge too long"))?;
        encoded.extend_from_slice(&len.to_be_bytes());
        encoded.extend_from_slice(edge);
    }
    Ok(encoded)
}

/// Decode a dependent's prior edge list.
pub fn decode_edge_list(bytes: &[u8]) -> Result<Vec<Vec<u8>>> {
    let mut pos = 0;
    let take = |pos: &mut usize, len: usize| -> Result<&[u8]> {
        let end = pos
            .checked_add(len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| Error::corrupt("truncated edge list"))?;
        let slice = &bytes[*pos..end];
        *pos = end;
        Ok(slice)
    };
    let raw = take(&mut pos, 4)?;
    let count = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let mut edges = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let raw = take(&mut pos, 4)?;
        let len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
        edges.push(take(&mut pos, len)?.to_vec());
    }
    if pos != bytes.len() {
        return Err(Error::corrupt("trailing edge-list bytes"));
    }
    Ok(edges)
}

/// Encode a code artifact: Wasm bytes plus validated manifest.
pub fn encode_code(wasm: &[u8], manifest: &[u8]) -> Result<Vec<u8>> {
    let wasm_len = u32::try_from(wasm.len()).map_err(|_| Error::corrupt("wasm too large"))?;
    let manifest_len =
        u32::try_from(manifest.len()).map_err(|_| Error::corrupt("manifest too large"))?;
    let mut encoded = Vec::with_capacity(wasm.len() + manifest.len() + 8);
    encoded.extend_from_slice(&wasm_len.to_be_bytes());
    encoded.extend_from_slice(wasm);
    encoded.extend_from_slice(&manifest_len.to_be_bytes());
    encoded.extend_from_slice(manifest);
    Ok(encoded)
}

/// Decode a code artifact into Wasm bytes and manifest.
pub fn decode_code(bytes: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut pos = 0;
    let take = |pos: &mut usize, len: usize| -> Result<&[u8]> {
        let end = pos
            .checked_add(len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| Error::corrupt("truncated code artifact"))?;
        let slice = &bytes[*pos..end];
        *pos = end;
        Ok(slice)
    };
    let raw = take(&mut pos, 4)?;
    let wasm_len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let wasm = take(&mut pos, wasm_len)?.to_vec();
    let raw = take(&mut pos, 4)?;
    let manifest_len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let manifest = take(&mut pos, manifest_len)?.to_vec();
    if pos != bytes.len() {
        return Err(Error::corrupt("trailing code bytes"));
    }
    Ok((wasm, manifest))
}

/// Encode a meta scalar: big-endian `u64`.
pub fn encode_u64(value: u64) -> [u8; 8] {
    value.to_be_bytes()
}

/// Decode a meta scalar, rejecting any other length.
pub fn decode_u64(bytes: &[u8]) -> Result<u64> {
    if bytes.len() != 8 {
        return Err(Error::corrupt("bad u64 length"));
    }
    Ok(u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

/// Encode retention floors: count plus big-endian `u64` entries.
pub fn encode_floors(floors: &[u64]) -> Result<Vec<u8>> {
    let count = u32::try_from(floors.len()).map_err(|_| Error::corrupt("too many floors"))?;
    let mut encoded = Vec::with_capacity(floors.len() * 8 + 4);
    encoded.extend_from_slice(&count.to_be_bytes());
    for floor in floors {
        encoded.extend_from_slice(&floor.to_be_bytes());
    }
    Ok(encoded)
}

/// Decode retention floors.
pub fn decode_floors(bytes: &[u8]) -> Result<Vec<u64>> {
    if bytes.len() < 4 || !(bytes.len() - 4).is_multiple_of(8) {
        return Err(Error::corrupt("bad floors length"));
    }
    let count = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    // The count must agree with the bytes before it sizes anything.
    if count != (bytes.len() - 4) / 8 {
        return Err(Error::corrupt("floors count mismatch"));
    }
    let (chunks, _) = bytes[4..].as_chunks::<8>();
    Ok(chunks
        .iter()
        .map(|chunk| u64::from_be_bytes(*chunk))
        .collect())
}

/// Canonical JSON string encoded using one LZ4 match with an explicit length
/// extension. The 4 GiB case needs only about 16 MiB of test storage.
#[cfg(test)]
pub(crate) fn test_v7_block(size: u32) -> Vec<u8> {
    let mut packed = size.to_le_bytes().to_vec();
    packed.extend_from_slice(&[0x2f, b'"', b'0', 1, 0]);
    let extension = size as usize - 2 - 19 - 5;
    packed.resize(packed.len() + extension / 255, 255);
    packed.push((extension % 255) as u8);
    packed.extend_from_slice(&[0x50, b'0', b'0', b'0', b'0', b'"']);
    packed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_rows_cross_every_revision_width_and_record_size_boundary() {
        let mut revisions = vec![1, 2, 55, 56, 57, 58, 0x80_8080, u64::MAX];
        for width in 1..8 {
            let next = 1u64 << (width * 8);
            revisions.extend([next - 1, next, next + 1]);
        }
        let sizes = [
            0, 1, 2, 3, 4, 12, 13, 14, 127, 128, 129, 16_383, 16_384, 16_385,
        ];
        for size in sizes {
            let mut random = 0xace1u32;
            let noisy: Vec<_> = (0..size)
                .map(|_| {
                    random ^= random << 13;
                    random ^= random >> 17;
                    random ^= random << 5;
                    b'!' + (random % 91) as u8
                })
                .collect();
            for body in [vec![b'x'; size], noisy] {
                for &revision in &revisions {
                    let bytes = pack_record(&body, revision).unwrap();
                    let frame = record_frame(&bytes).unwrap();
                    assert_eq!(frame.revision, revision);
                    assert_eq!(frame.size(), size);
                    assert_eq!(frame.unpack().unwrap(), body);
                    // The fixed v8 envelope with this very same block is an
                    // available fallback, regardless of the widths or escaping.
                    assert!(bytes.len() <= pack_value(&body).len() + 12);
                }
            }
        }
        assert!(pack_record(b"42", 0).is_err());
    }

    #[test]
    fn compact_raw_and_compressed_frames_have_no_redundant_length_prefix() {
        let raw = b"1234";
        for (revision, width) in [
            (1, 1),
            (56, 1),
            (57, 2),
            (255, 2),
            (256, 3),
            (1 << 24, 5),
            (1 << 32, 6),
            (1 << 63, 9),
            (u64::MAX, 9),
        ] {
            let bytes = pack_record(raw, revision).unwrap();
            assert_eq!(bytes.len(), width + raw.len());
            assert!(record_frame(&bytes).unwrap().lz4_size.is_none());
            assert_eq!(&bytes[width..], raw);
        }
        let ambiguous = pack_record(raw, 0x80_8080).unwrap();
        assert_eq!(ambiguous[0], DIRECT + 2); // alternate raw, 3 stamp bytes
        assert_eq!(ambiguous.len(), 4 + raw.len());
        assert_eq!(record_frame(&ambiguous).unwrap().revision, 0x80_8080);
        let body = vec![b'1'; (1 << 21) + 1];
        let packed = pack_record(&body, 1).unwrap();
        let frame = record_frame(&packed).unwrap();
        assert_eq!(frame.lz4_size, Some(body.len()));
        // One control byte and four LEB128 length bytes for this 22-bit size.
        assert_eq!(packed.len(), frame.payload.len() + 5);
        let wide = pack_record(&body, 0x0180_8080_8080_8080).unwrap();
        assert_eq!(wide[0], COMPRESSED | (DIRECT + 7)); // alternate compressed
        assert_eq!(record_frame(&wide).unwrap().unpack().unwrap(), body);

        // Both candidate prefixes can be valid v7 sizes when the physical
        // block exceeds 16 MiB. A fixed header then beats escaped compact.
        let mut mixed = Vec::with_capacity(18 << 20);
        let mut rng = 1u32;
        for _ in 0..(17 << 20) {
            rng ^= rng << 13;
            rng ^= rng >> 17;
            rng ^= rng << 5;
            mixed.push(32 + (rng as u8) % 95);
        }
        mixed.resize(18 << 20, b'x');
        let fixed = pack_record(&mixed, 0x0180_8080_8080_8080).unwrap();
        assert!(fixed.starts_with(&OLD_STAMPED));
        assert_eq!(record_frame(&fixed).unwrap().unpack().unwrap(), mixed);
    }

    #[test]
    fn genuine_large_v7_blocks_and_fixed_v8_frames_keep_their_own_stamps() {
        assert_eq!(
            unpack_value(&test_v7_block(16_384)).unwrap(),
            format!("\"{}\"", "0".repeat(16_382)).as_bytes()
        );
        for size in [0x8000_0080, u32::MAX - 1, u32::MAX] {
            let mut historical = test_v7_block(size);
            let block_len = historical.len() - 4;
            if size == u32::MAX {
                normalize_v7_record(&mut historical).unwrap();
                assert_eq!(historical.len(), block_len + 4);
                assert!(historical.starts_with(&NORMALIZED_V7));
            }
            let frame = record_frame(&historical).unwrap();
            assert_eq!(frame.revision, 0);
            assert_eq!(frame.size(), size as usize);
            assert_eq!(frame.payload.len(), block_len);
            assert_eq!(&frame.payload[..5], &[0x2f, b'"', b'0', 1, 0]);
            assert_eq!(
                &frame.payload[block_len - 6..],
                &[0x50, b'0', b'0', b'0', b'0', b'"']
            );
        }
        // A v8/v9 frame has priority regardless of payload length and revision.
        let mut fixed = OLD_STAMPED.to_vec();
        fixed.extend_from_slice(&u64::MAX.to_be_bytes());
        fixed.extend_from_slice(&test_v7_block(u32::MAX));
        let frame = record_frame(&fixed).unwrap();
        assert_eq!(frame.revision, u64::MAX);
        assert_eq!(frame.size(), u32::MAX as usize);
    }

    #[test]
    fn malformed_compact_frames_fail_before_allocating_output() {
        assert_eq!(unpack_value(&pack_value(&[])).unwrap(), b"");
        assert_eq!(unpack_value(&[1, 0, 0, 0, 0x10, b'0']).unwrap(), b"0");
        for bad in [
            vec![],
            vec![0x7f],
            vec![0xb8],                               // truncated revision
            vec![0xb8, 1 ^ 0x80],                     // nonminimal revision one
            vec![0xb9, 0xff, 0x80],                   // nonminimal two-byte revision
            vec![0xc0, 0x80, 0],                      // nonminimal LZ4 size
            vec![0xc0, 0xff, 0xff, 0xff, 0xff, 0x10], // overflow
            vec![0xc0, 127],                          // impossible expansion
            vec![0xc0, 1, 0],                         // block produces zero bytes
            vec![0xb8, 0x80],                         // zero revision on raw data
        ] {
            assert!(unpack_value(&bad).is_err(), "{bad:x?}");
        }
        let mut impossible_legacy = OLD_STAMPED.to_vec();
        impossible_legacy.push(0);
        assert!(normalize_v7_record(&mut impossible_legacy).is_err());
    }

    #[test]
    fn values_pack_and_unpack() {
        let json = br#"{"title":"Buy milk","count":2}"#;
        let packed = pack_value(json);
        assert_eq!(unpack_value(&packed).unwrap(), json);
        assert!(unpack_value(b"not lz4").is_err());
    }

    #[test]
    fn huge_size_prefixes_fail_without_allocating() {
        // A 4 GiB size prefix over a few payload bytes.
        let mut packed = u32::MAX.to_le_bytes().to_vec();
        packed.extend_from_slice(b"\x10a");
        let error = unpack_value(&packed).unwrap_err();
        assert!(matches!(error, Error::Corrupt(_)), "{error}");
        // Highly compressible values still round-trip.
        let zeros = vec![b'0'; 1 << 20];
        assert_eq!(unpack_value(&pack_value(&zeros)).unwrap(), zeros);
    }

    #[test]
    fn huge_floor_counts_fail_without_allocating() {
        assert!(decode_floors(&u32::MAX.to_be_bytes()).is_err());
        let mut short = u32::MAX.to_be_bytes().to_vec();
        short.extend_from_slice(&7u64.to_be_bytes());
        assert!(decode_floors(&short).is_err());
    }

    #[test]
    fn invalid_outcomes_keep_pins_without_payload() {
        let outcome = DerivedOutcome::invalidated_pin([4u8; crate::storage::keys::HASH_LEN]);
        assert!(!outcome.servable());
        let encoded = encode_outcome(&outcome);
        assert_eq!(decode_outcome(&encoded).unwrap(), outcome);
        let mut trailing = encoded;
        trailing.push(b'x');
        assert!(decode_outcome(&trailing).is_err());
    }

    #[test]
    fn outcomes_round_trip_with_pins_and_times() {
        for time in [
            OutcomeTime::Always,
            OutcomeTime::Between {
                from: 10,
                until: 20,
            },
            OutcomeTime::At(u64::MAX),
        ] {
            let outcome = DerivedOutcome {
                code: [3u8; crate::storage::keys::HASH_LEN],
                pinned: true,
                time,
                body: OutcomeBody::Error(br#"{"code":"x"}"#.to_vec()),
            };
            let encoded = encode_outcome(&outcome);
            assert_eq!(decode_outcome(&encoded).unwrap(), outcome);
        }
        let between = encode_outcome(&DerivedOutcome {
            code: [3u8; crate::storage::keys::HASH_LEN],
            pinned: false,
            time: OutcomeTime::Between { from: 1, until: 2 },
            body: OutcomeBody::Value(b"1".to_vec()),
        });
        // Truncated inside the time or before it, and an unknown time tag.
        assert!(decode_outcome(&between[..40]).is_err());
        assert!(decode_outcome(&between[..34]).is_err());
        let mut unknown = between.clone();
        unknown[34] = 0x07;
        assert!(decode_outcome(&unknown).is_err());
        assert!(decode_outcome(&between[..1]).is_err());
        assert!(decode_outcome(&[0x02, OUTCOME_VALUE]).is_err());
        assert!(decode_outcome(&[0x00, 0x09]).is_err());
    }

    #[test]
    fn outcome_times_bound_when_they_serve() {
        assert!(OutcomeTime::Always.serves_at(0));
        let between = OutcomeTime::Between {
            from: 10,
            until: 20,
        };
        assert!(!between.serves_at(9));
        assert!(between.serves_at(10) && between.serves_at(19));
        assert!(!between.serves_at(20));
        assert!(OutcomeTime::At(10).serves_at(10));
        assert!(!OutcomeTime::At(10).serves_at(11));
    }

    #[test]
    fn edge_lists_round_trip() {
        let edges = vec![vec![1, 2], vec![3]];
        let encoded = encode_edge_list(&edges).unwrap();
        assert_eq!(decode_edge_list(&encoded).unwrap(), edges);
        assert!(decode_edge_list(&encoded[..encoded.len() - 1]).is_err());
        let mut trailing = encoded.clone();
        trailing.push(0x00);
        assert!(decode_edge_list(&trailing).is_err());
    }

    #[test]
    fn code_artifacts_round_trip() {
        let (wasm, manifest) = (vec![0x00, 0x61], vec![0x05, 0x01]);
        let encoded = encode_code(&wasm, &manifest).unwrap();
        assert_eq!(decode_code(&encoded).unwrap(), (wasm, manifest));
        assert!(decode_code(&encoded[..3]).is_err());
    }

    #[test]
    fn scalars_and_floors_round_trip() {
        assert_eq!(decode_u64(&encode_u64(u64::MAX)).unwrap(), u64::MAX);
        assert!(decode_u64(&[1, 2, 3]).is_err());
        let floors = vec![1, 40, 300];
        let encoded = encode_floors(&floors).unwrap();
        assert_eq!(decode_floors(&encoded).unwrap(), floors);
        assert!(decode_floors(&encoded[..5]).is_err());
    }
}
