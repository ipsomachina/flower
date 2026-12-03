//! Lowercase hex: the one text codec for binary fields, cursors, queue
//! IDs and claim tokens. Decoding accepts only the canonical lowercase
//! form, so every binary value has exactly one spelling.

const DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Encode bytes as lowercase hex.
pub fn encode(bytes: &[u8]) -> String {
    encode_prefixed("", bytes)
}

pub(crate) fn encode_prefixed(prefix: &str, bytes: &[u8]) -> String {
    let mut text = String::with_capacity(prefix.len() + bytes.len() * 2);
    text.push_str(prefix);
    for byte in bytes {
        text.push(DIGITS[(byte >> 4) as usize] as char);
        text.push(DIGITS[(byte & 0x0F) as usize] as char);
    }
    text
}

fn byte([high, low]: &[u8; 2]) -> Option<u8> {
    let nibble = |digit: u8| match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        _ => None,
    };
    Some(nibble(*high)? << 4 | nibble(*low)?)
}

fn pairs(text: &str) -> Option<&[[u8; 2]]> {
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    rest.is_empty().then_some(pairs)
}

/// Decode lowercase hex, or `None` for odd lengths and any other digit.
pub fn decode(text: &str) -> Option<Vec<u8>> {
    pairs(text)?.iter().map(byte).collect()
}

/// Decode a fixed-size identifier directly into its binary representation.
pub(crate) fn decode_array<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits: &[[u8; 2]; N] = pairs(text)?.try_into().ok()?;
    let mut bytes = [0; N];
    for (out, pair) in bytes.iter_mut().zip(digits) {
        *out = byte(pair)?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trips_lowercase_only() {
        let bytes = vec![0x00, 0xAB, 0xFF, 0x10];
        assert_eq!(encode(&bytes), "00abff10");
        assert_eq!(decode("00abff10").unwrap(), bytes);
        assert_eq!(decode("").unwrap(), Vec::<u8>::new());
        assert!(decode("abc").is_none());
        assert!(decode("zz").is_none());
        assert!(decode("AB").is_none());
    }
}
