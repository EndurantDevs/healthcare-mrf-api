use crate::compact_model::to_io_error;
use memchr::memchr2;
use memchr::memchr3;
use ptg2_scanner::config::READ_BUF_SIZE;
use ptg2_scanner::input::buffered_json_reader;
use std::io;
use std::io::Cursor;
use std::io::Read;
use struson::reader::JsonReader;
use struson::reader::JsonStreamReader;

pub(crate) struct PrefixReader<R: Read> {
    pub(crate) prefix: Cursor<Vec<u8>>,
    pub(crate) inner: R,
}

impl<R: Read> PrefixReader<R> {
    pub(crate) fn new(prefix: Vec<u8>, inner: R) -> Self {
        Self {
            prefix: Cursor::new(prefix),
            inner,
        }
    }
}

impl<R: Read> Read for PrefixReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.prefix.read(buf)?;
        if read > 0 {
            return Ok(read);
        }
        self.inner.read(buf)
    }
}

pub(crate) fn drain_reader_to_eof(reader: &mut impl Read) -> io::Result<()> {
    let mut discard = vec![0u8; 64 * 1024];
    while reader.read(&mut discard)? > 0 {}
    Ok(())
}

pub(crate) struct BufferedJsonByteReader<R: Read> {
    pub(crate) inner: R,
    pub(crate) buffer: Vec<u8>,
    pub(crate) pos: usize,
    pub(crate) filled: usize,
}

struct JsonDelimiterStack {
    pub(crate) inline: [u8; 64],
    pub(crate) len: usize,
    pub(crate) heap: Option<Vec<u8>>,
}

impl JsonDelimiterStack {
    pub(crate) fn new(first: u8) -> Self {
        let mut stack = Self {
            inline: [0; 64],
            len: 0,
            heap: None,
        };
        stack.push(match first {
            b'{' => b'}',
            b'[' => b']',
            _ => unreachable!(),
        });
        stack
    }

    pub(crate) fn push(&mut self, delimiter: u8) {
        if let Some(heap) = self.heap.as_mut() {
            heap.push(delimiter);
        } else if self.len < self.inline.len() {
            self.inline[self.len] = delimiter;
            self.len += 1;
        } else {
            let mut heap = Vec::with_capacity(self.inline.len() * 2);
            heap.extend_from_slice(&self.inline);
            heap.push(delimiter);
            self.heap = Some(heap);
        }
    }

    pub(crate) fn pop(&mut self) -> Option<u8> {
        if let Some(heap) = self.heap.as_mut() {
            return heap.pop();
        }
        if self.len == 0 {
            return None;
        }
        self.len -= 1;
        Some(self.inline[self.len])
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.heap
            .as_ref()
            .map_or(self.len == 0, |heap| heap.is_empty())
    }
}

impl<R: Read> BufferedJsonByteReader<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            inner,
            buffer: vec![0u8; READ_BUF_SIZE],
            pos: 0,
            filled: 0,
        }
    }

    pub(crate) fn fill(&mut self) -> io::Result<bool> {
        if self.pos < self.filled {
            return Ok(true);
        }
        self.filled = self.inner.read(&mut self.buffer)?;
        self.pos = 0;
        Ok(self.filled > 0)
    }

    pub(crate) fn peek_byte(&mut self) -> io::Result<Option<u8>> {
        if !self.fill()? {
            return Ok(None);
        }
        Ok(Some(self.buffer[self.pos]))
    }

    pub(crate) fn next_byte(&mut self) -> io::Result<Option<u8>> {
        if !self.fill()? {
            return Ok(None);
        }
        let byte = self.buffer[self.pos];
        self.pos += 1;
        Ok(Some(byte))
    }

    pub(crate) fn skip_whitespace(&mut self) -> io::Result<()> {
        while matches!(self.peek_byte()?, Some(b' ' | b'\n' | b'\r' | b'\t')) {
            self.pos += 1;
        }
        Ok(())
    }

    pub(crate) fn consume_if(&mut self, expected: u8) -> io::Result<bool> {
        self.skip_whitespace()?;
        if self.peek_byte()? == Some(expected) {
            self.pos += 1;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn expect_byte(&mut self, expected: u8) -> io::Result<()> {
        self.skip_whitespace()?;
        match self.next_byte()? {
            Some(actual) if actual == expected => Ok(()),
            Some(actual) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "expected JSON byte {:?}, got {:?}",
                    expected as char, actual as char
                ),
            )),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("expected JSON byte {:?}", expected as char),
            )),
        }
    }

    pub(crate) fn read_string_name<'a>(
        &mut self,
        bytes: &'a mut Vec<u8>,
        decoded: &'a mut String,
    ) -> io::Result<&'a str> {
        self.skip_whitespace()?;
        if self.next_byte()? != Some(b'"') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected JSON string",
            ));
        }
        bytes.clear();
        bytes.push(b'"');
        let mut escape = false;
        loop {
            let Some(byte) = self.next_byte()? else {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unterminated JSON string",
                ));
            };
            bytes.push(byte);
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                break;
            }
        }
        let inner = &bytes[1..bytes.len().saturating_sub(1)];
        if !inner.contains(&b'\\') {
            return std::str::from_utf8(inner).map_err(to_io_error);
        }
        *decoded = serde_json::from_slice(bytes).map_err(to_io_error)?;
        Ok(decoded.as_str())
    }

    pub(crate) fn capture_value_bytes_into(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        bytes.clear();
        self.capture_value_bytes_append(bytes)
    }

    pub(crate) fn capture_value_bytes_append(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        self.skip_whitespace()?;
        let Some(first) = self.next_byte()? else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "expected JSON value",
            ));
        };
        bytes.push(first);
        match first {
            b'"' => {
                self.capture_string_tail(bytes)?;
            }
            b'{' | b'[' => {
                self.capture_nested_tail(bytes, first)?;
            }
            _ => loop {
                if !self.fill()? {
                    break;
                }
                let start = self.pos;
                while self.pos < self.filled {
                    let byte = self.buffer[self.pos];
                    if matches!(byte, b',' | b']' | b'}' | b' ' | b'\n' | b'\r' | b'\t') {
                        break;
                    }
                    self.pos += 1;
                }
                bytes.extend_from_slice(&self.buffer[start..self.pos]);
                if self.pos < self.filled {
                    break;
                }
            },
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn capture_object_bytes_append(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        self.skip_whitespace()?;
        if self.next_byte()? != Some(b'{') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected JSON object",
            ));
        }
        bytes.push(b'{');
        self.capture_object_tail_append(bytes)
    }

    pub(crate) fn capture_next_array_object_bytes_append(
        &mut self,
        bytes: &mut Vec<u8>,
        first: &mut bool,
    ) -> io::Result<bool> {
        self.skip_whitespace()?;
        if *first {
            match self.next_byte()? {
                Some(b']') => return Ok(false),
                Some(b'{') => *first = false,
                Some(_) | None => {
                    *first = false;
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "expected JSON object",
                    ));
                }
            }
        } else {
            match self.next_byte()? {
                Some(b']') => return Ok(false),
                Some(b',') => {}
                Some(actual) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("expected JSON byte {:?}, got {:?}", ',', actual as char),
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("expected JSON byte {:?}", ','),
                    ));
                }
            }
            self.skip_whitespace()?;
            if self.next_byte()? != Some(b'{') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected JSON object",
                ));
            }
        }
        bytes.push(b'{');
        self.capture_object_tail_append(bytes)?;
        Ok(true)
    }

    pub(crate) fn capture_object_tail_append(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        let mut depth = 1usize;
        let mut in_string = false;
        let mut escaped = false;
        'capture: loop {
            if !self.fill()? {
                break;
            }
            let start = self.pos;
            while self.pos < self.filled {
                if in_string {
                    if escaped {
                        self.pos += 1;
                        escaped = false;
                        continue;
                    }
                    let remaining = &self.buffer[self.pos..self.filled];
                    let Some(offset) = memchr2(b'\\', b'"', remaining) else {
                        self.pos = self.filled;
                        break;
                    };
                    self.pos += offset + 1;
                    if self.buffer[self.pos - 1] == b'\\' {
                        escaped = true;
                    } else {
                        in_string = false;
                    }
                    continue;
                }
                let remaining = &self.buffer[self.pos..self.filled];
                let Some(offset) = memchr3(b'"', b'{', b'}', remaining) else {
                    self.pos = self.filled;
                    break;
                };
                self.pos += offset + 1;
                match self.buffer[self.pos - 1] {
                    b'"' => in_string = true,
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            bytes.extend_from_slice(&self.buffer[start..self.pos]);
                            break 'capture;
                        }
                    }
                    _ => unreachable!(),
                }
            }
            bytes.extend_from_slice(&self.buffer[start..self.pos]);
        }
        if depth == 0 {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unterminated JSON object",
            ))
        }
    }

    pub(crate) fn capture_string_tail(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        let mut escape = false;
        'capture: loop {
            if !self.fill()? {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unterminated JSON string",
                ));
            }
            let start = self.pos;
            while self.pos < self.filled {
                let byte = self.buffer[self.pos];
                self.pos += 1;
                if escape {
                    escape = false;
                } else if byte == b'\\' {
                    escape = true;
                } else if byte == b'"' {
                    bytes.extend_from_slice(&self.buffer[start..self.pos]);
                    break 'capture;
                }
            }
            bytes.extend_from_slice(&self.buffer[start..self.pos]);
        }
        Ok(())
    }

    pub(crate) fn capture_nested_tail(&mut self, bytes: &mut Vec<u8>, first: u8) -> io::Result<()> {
        let mut stack = JsonDelimiterStack::new(first);
        let mut in_string = false;
        let mut escape = false;
        'capture: loop {
            if !self.fill()? {
                break;
            }
            let start = self.pos;
            while self.pos < self.filled {
                let byte = self.buffer[self.pos];
                self.pos += 1;
                if in_string {
                    if escape {
                        escape = false;
                    } else if byte == b'\\' {
                        escape = true;
                    } else if byte == b'"' {
                        in_string = false;
                    }
                    continue;
                }
                match byte {
                    b'"' => {
                        in_string = true;
                        escape = false;
                    }
                    b'{' => stack.push(b'}'),
                    b'[' => stack.push(b']'),
                    b'}' | b']' => {
                        if stack.pop() != Some(byte) {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "mismatched JSON delimiter",
                            ));
                        }
                        if stack.is_empty() {
                            bytes.extend_from_slice(&self.buffer[start..self.pos]);
                            break 'capture;
                        }
                    }
                    _ => {}
                }
            }
            bytes.extend_from_slice(&self.buffer[start..self.pos]);
        }
        if stack.is_empty() {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unterminated JSON value",
            ))
        }
    }

    pub(crate) fn into_unread_reader(self) -> PrefixReader<R> {
        PrefixReader::new(self.buffer[self.pos..self.filled].to_vec(), self.inner)
    }

    pub(crate) fn drain_inner_to_eof(&mut self) -> io::Result<()> {
        self.pos = self.filled;
        drain_reader_to_eof(&mut self.inner)
    }
}

pub(crate) fn next_array_value<R: Read>(
    reader: &mut BufferedJsonByteReader<R>,
    first: &mut bool,
) -> io::Result<bool> {
    reader.skip_whitespace()?;
    if reader.consume_if(b']')? {
        return Ok(false);
    }
    if *first {
        *first = false;
    } else {
        reader.expect_byte(b',')?;
        reader.skip_whitespace()?;
    }
    Ok(true)
}

fn mark_compact_top_level_array_seen(
    name: &str,
    saw_provider_references: &mut bool,
    saw_in_network: &mut bool,
) -> io::Result<()> {
    let seen = match name {
        "provider_references" => saw_provider_references,
        "in_network" => saw_in_network,
        _ => return Ok(()),
    };
    if std::mem::replace(seen, true) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "duplicate PTG top-level array",
        ));
    }
    Ok(())
}

pub(crate) fn finish_compact_rate_object<R: Read>(
    mut json_reader: JsonStreamReader<R>,
    mut saw_provider_references: bool,
    mut saw_in_network: bool,
) -> io::Result<()> {
    while json_reader.has_next().map_err(to_io_error)? {
        let name = json_reader.next_name_owned().map_err(to_io_error)?;
        mark_compact_top_level_array_seen(
            &name,
            &mut saw_provider_references,
            &mut saw_in_network,
        )?;
        json_reader.skip_value().map_err(to_io_error)?;
    }
    json_reader.end_object().map_err(to_io_error)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)
}

pub(crate) fn validate_compact_rate_object_suffix<R: Read>(reader: R) -> io::Result<()> {
    let prefix = br#"{"provider_references":null,"in_network":null"#.to_vec();
    let mut json_reader = buffered_json_reader(PrefixReader::new(prefix, reader));
    json_reader.begin_object().map_err(to_io_error)?;
    finish_compact_rate_object(json_reader, false, false)
}
