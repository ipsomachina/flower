//! Bounded frames allow a forward-only engine stream to embed Parquet
//! files, whose readers need random access to the footer.

use std::io::{self, Cursor, Read, Write};

use crate::{snapshot::write_row, storage::codec::unpacked_size};

use super::{columns, invalid};

const END: u8 = 0;
const RAW: u8 = 1;
const PARQUET: u8 = 2;
const RAW_BYTES: usize = 128 << 10;
const MAX_FRAME: usize = 4 * columns::BYTES;

pub struct Frames<W> {
    out: W,
    raw: Vec<u8>,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
    collection: Vec<u8>,
    prefix: usize,
    size: usize,
}

fn emit(out: &mut impl Write, kind: u8, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() || bytes.len() > MAX_FRAME {
        return Err(invalid("invalid snapshot frame size"));
    }
    out.write_all(&[kind])?;
    out.write_all(&(bytes.len() as u32).to_be_bytes())?;
    out.write_all(bytes)
}

impl<W: Write> Frames<W> {
    pub fn new(out: W, db: &[u8]) -> Self {
        Self {
            out,
            raw: Vec::with_capacity(RAW_BYTES),
            rows: Vec::new(),
            collection: Vec::new(),
            prefix: db.len() + 2 * size_of::<u32>(),
            size: 0,
        }
    }

    fn flush_raw(&mut self) -> io::Result<()> {
        if !self.raw.is_empty() {
            emit(&mut self.out, RAW, &self.raw)?;
            self.raw.clear();
        }
        Ok(())
    }

    fn flush_rows(&mut self) -> io::Result<()> {
        if !self.rows.is_empty() {
            let bytes = columns::encode(std::mem::take(&mut self.rows))?;
            emit(&mut self.out, PARQUET, &bytes)?;
            self.size = 0;
        }
        Ok(())
    }

    pub fn record(&mut self, key: &[u8], packed: &[u8]) -> io::Result<()> {
        let collection = key
            .get(..self.prefix)
            .ok_or_else(|| invalid("short record key"))?;
        let size = key.len() + packed.len() + unpacked_size(packed).map_err(invalid)? + 8;
        if size > columns::BYTES {
            return write_row(self, key, packed);
        }
        self.flush_raw()?;
        if self.collection != collection
            || self.size + size > columns::BYTES
            || self.rows.len() == columns::ROWS
        {
            self.flush_rows()?;
            self.collection = collection.to_vec();
        }
        self.rows.push((key.to_vec(), packed.to_vec()));
        self.size += size;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.flush_raw()?;
        self.flush_rows()?;
        self.out.write_all(&[END])
    }
}

impl<W: Write> Write for Frames<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.flush_rows()?;
        let n = bytes.len().min(RAW_BYTES - self.raw.len());
        self.raw.extend_from_slice(&bytes[..n]);
        if self.raw.len() == RAW_BYTES {
            self.flush_raw()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_rows()?;
        self.flush_raw()?;
        self.out.flush()
    }
}

pub struct Payload<R> {
    reader: R,
    frame: Cursor<Vec<u8>>,
    raw_left: usize,
    done: bool,
}

impl<R: Read> Payload<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            frame: Cursor::default(),
            raw_left: 0,
            done: false,
        }
    }
}

impl<R: Read> Read for Payload<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.done || buf.is_empty() {
            return Ok(0);
        }
        if self.raw_left == 0 && self.frame.position() == self.frame.get_ref().len() as u64 {
            // Release the previous decoded batch before allocating the next.
            self.frame = Cursor::default();
            let mut kind = [0];
            self.reader.read_exact(&mut kind)?;
            if kind[0] == END {
                self.done = true;
                return Ok(0);
            }
            let mut size = [0; 4];
            self.reader.read_exact(&mut size)?;
            let len = u32::from_be_bytes(size) as usize;
            if len == 0 || len > MAX_FRAME {
                return Err(invalid("invalid snapshot frame length"));
            }
            match kind[0] {
                RAW => self.raw_left = len,
                PARQUET => {
                    let mut frame = vec![0; len];
                    self.reader.read_exact(&mut frame)?;
                    self.frame = Cursor::new(columns::decode(frame)?);
                }
                _ => return Err(invalid("unexpected snapshot frame tag")),
            }
        }
        if self.raw_left != 0 {
            // Raw payloads can go straight into the consumer's row buffer.
            let n = buf.len().min(self.raw_left);
            self.reader.read_exact(&mut buf[..n])?;
            self.raw_left -= n;
            return Ok(n);
        }
        self.frame.read(buf)
    }
}
