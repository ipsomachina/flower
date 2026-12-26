//! Each browser Wasm instance owns its buffers. Configure the byte budget,
//! copy JSON into the slice returned by flower_input, evaluate once, then
//! copy the result from flower_output. Zero signals rejection.

use serde::{
    Deserialize, Serialize,
    de::{self, DeserializeOwned},
};
use std::io::{self, Write};

pub mod transitions;

/// Default limit for each encoded request and response, independently.
pub const DEFAULT_MAX_BYTES: usize = 1 << 20;

/// Require a JSON object. Serde also accepts positional arrays for a
/// derived struct, which would bypass its named wire contract.
pub struct Object<T>(pub T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct Map<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> de::Visitor<'de> for Map<T> {
            type Value = Object<T>;
            fn expecting(&self, out: &mut std::fmt::Formatter) -> std::fmt::Result {
                out.write_str("a JSON object")
            }
            fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        input.deserialize_map(Map(std::marker::PhantomData))
    }
}

/// Keep the serialization limit in the writer, including JSON escaping.
struct Output<'a> {
    bytes: &'a mut Vec<u8>,
    max_bytes: usize,
}

impl Write for Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.max_bytes - self.bytes.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.bytes
            .try_reserve(bytes.len())
            .map_err(|_| io::ErrorKind::OutOfMemory)?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Buffers {
    input: Vec<u8>,
    output: Vec<u8>,
    max_bytes: usize,
}

impl Default for Buffers {
    fn default() -> Self {
        Self {
            input: Vec::new(),
            output: Vec::new(),
            max_bytes: DEFAULT_MAX_BYTES,
        }
    }
}

impl Buffers {
    /// Set the byte limit without allocating it. Rust slices on wasm32 can
    /// address at most i32::MAX bytes. Reconfiguration invalidates prior calls.
    pub fn configure(&mut self, max_bytes: usize) -> bool {
        self.input.clear();
        self.output.clear();
        if !(1..=i32::MAX as usize).contains(&max_bytes) {
            return false;
        }
        self.max_bytes = max_bytes;
        true
    }

    /// Start a new call. A rejected length also invalidates any earlier call.
    pub fn input(&mut self, length: usize) -> Option<&mut [u8]> {
        self.input.clear();
        self.output.clear();
        if !(1..=self.max_bytes).contains(&length) {
            return None;
        }
        self.input.try_reserve_exact(length).ok()?;
        self.input.resize(length, 0);
        Some(&mut self.input)
    }

    /// Consume the input exactly once. Never expose a partial result.
    pub fn evaluate<I: DeserializeOwned, O: Serialize>(
        &mut self,
        model: fn(I) -> Option<O>,
    ) -> usize {
        self.output.clear();
        let result = serde_json::from_slice(&self.input).ok().and_then(model);
        self.input.clear();
        let writer = Output {
            bytes: &mut self.output,
            max_bytes: self.max_bytes,
        };
        if let Some(value) = result
            && serde_json::to_writer(writer, &value).is_err()
        {
            self.output.clear();
        }
        self.output.len()
    }

    pub fn output(&self) -> &[u8] {
        &self.output
    }
}

/// Export the version 1 browser ABI for a pure function `fn(Input) -> Option<Output>`.
/// Build a cdylib for wasm32-unknown-unknown. Each instance owns its buffers.
#[macro_export]
macro_rules! export {
    ($model:path) => {
        std::thread_local! {
            static BUFFERS: std::cell::RefCell<$crate::Buffers> = Default::default();
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flower_version() -> u32 {
            1
        }

        // Optional, versioned exports work independently of the preview
        // buffers, including when the login has a very small byte budget.
        #[unsafe(no_mangle)]
        pub extern "C" fn flower_view_order_v1(
            history: u32,
            previous: u64,
            incoming: u64,
            reset: bool,
            missing: bool,
            wider: bool,
        ) -> u32 {
            use $crate::transitions::{History, view_order};
            let history = match history {
                1 => History::First,
                2 => History::Changed,
                3 => History::Same { previous, incoming },
                _ => History::Unknown,
            };
            view_order(history, reset, missing, wider) as u32
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flower_settle_v1(
            reply: u32,
            attempts: u32,
            budget: u32,
            renewed: bool,
        ) -> u32 {
            use $crate::transitions::{Reply, settle};
            let reply = match reply {
                1 => Reply::Receipt,
                2 => Reply::Retry,
                3 => Reply::Authorization,
                4 => Reply::Verify,
                5 => Reply::Blocked,
                _ => return 0,
            };
            settle(reply, attempts, budget, renewed) as u32
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flower_configure(max_bytes: u32) -> u32 {
            BUFFERS.with_borrow_mut(|b| u32::from(b.configure(max_bytes as usize)))
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flower_input(length: u32) -> u32 {
            BUFFERS.with_borrow_mut(|b| {
                b.input(length as usize)
                    .map_or(0, |s| s.as_mut_ptr() as u32)
            })
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flower_evaluate() -> u32 {
            BUFFERS.with_borrow_mut(|b| b.evaluate($model) as u32)
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn flower_output() -> u32 {
            BUFFERS.with_borrow(|b| match b.output() {
                [] => 0,
                bytes => bytes.as_ptr() as u32,
            })
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_preserves_adjacent_numbers_and_canonical_maximum() {
        let mut b = Buffers::default();
        for value in [1.0000000000000007, 1.0000000000000009, f64::MAX] {
            let input = value.to_string();
            b.input(input.len())
                .unwrap()
                .copy_from_slice(input.as_bytes());
            // Return the bits so a second JSON float conversion cannot mask a misread.
            assert_ne!(b.evaluate(|n: f64| Some(n.to_bits())), 0);
            assert_eq!(
                serde_json::from_slice::<u64>(b.output()).unwrap(),
                value.to_bits()
            );
        }
    }

    #[test]
    fn rejects_bad_lengths_and_consumes_only_new_input() {
        let mut b = Buffers::default();
        assert!(b.input(0).is_none());
        assert!(b.input(DEFAULT_MAX_BYTES).is_some());
        assert!(b.input(DEFAULT_MAX_BYTES + 1).is_none());
        for input in [b"null".as_slice(), b"1 2", b"\xff", b"1"] {
            b.input(input.len()).unwrap().copy_from_slice(input);
            assert_eq!(b.evaluate(Some::<u32>), usize::from(input == b"1"));
        }
        assert_eq!(b.output(), b"1");
        assert_eq!(b.evaluate(Some::<u32>), 0);
        assert!(b.output().is_empty());
    }

    #[test]
    fn limits_the_encoded_result_and_clears_failed_calls() {
        let mut b = Buffers::default();
        b.input(1).unwrap()[0] = b'0';
        assert_eq!(
            b.evaluate(|_: u8| Some("x".repeat(DEFAULT_MAX_BYTES - 2))),
            DEFAULT_MAX_BYTES
        );
        b.input(1).unwrap()[0] = b'1';
        assert!(b.output().is_empty());
        assert_eq!(
            b.evaluate(|_: u8| Some("\n".repeat(DEFAULT_MAX_BYTES / 2))),
            0
        );
        assert!(b.output().is_empty());
        b.input(1).unwrap()[0] = b'2';
        assert_eq!(b.evaluate(|_: u8| None::<u8>), 0);
    }

    #[test]
    fn configures_both_directions_per_instance_without_eager_allocation() {
        let mut b = Buffers::default();
        assert!(!b.configure(0));
        assert!(!b.configure(i32::MAX as usize + 1));
        assert!(b.configure(i32::MAX as usize));
        assert!(b.input.is_empty() && b.input.capacity() == 0);
        assert!(b.input(DEFAULT_MAX_BYTES + 1).is_some());
        assert!(b.configure(4));
        assert!(b.input(5).is_none());
        b.input(4).unwrap().copy_from_slice(b"true");
        assert_eq!(b.evaluate(|_: bool| Some("é")), 4);
        assert_eq!(b.output(), b"\"\xc3\xa9\"");
        b.input(1).unwrap()[0] = b'0';
        assert_eq!(b.evaluate(|_: u8| Some("é!")), 0);
        assert!(b.output().is_empty());
        assert!(Buffers::default().input(5).is_some());
    }

    #[test]
    fn allows_outputs_above_the_default_and_invalidates_in_flight_calls() {
        let mut b = Buffers::default();
        assert!(b.configure(DEFAULT_MAX_BYTES + 1));
        b.input(1).unwrap()[0] = b'1';
        assert_eq!(
            b.evaluate(|_: u8| Some("x".repeat(DEFAULT_MAX_BYTES - 1))),
            DEFAULT_MAX_BYTES + 1
        );
        assert!(b.configure(1));
        assert!(b.output().is_empty());
        b.input(1).unwrap()[0] = b'1';
        assert!(!b.configure(0));
        assert_eq!(b.evaluate(Some::<u8>), 0);
    }
}
