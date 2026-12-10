use crate::CobsError;
use commkit::BufferTooSmall;

/// Conservative encoded-body bound, excluding the zero delimiter. None on overflow.
pub const fn max_encoded_len(len: usize) -> Option<usize> {
    match len.checked_add(len / 254) {
        Some(size) => size.checked_add(1),
        None => None,
    }
}

/// Exact encoded-body size, excluding the zero delimiter.
pub fn encoded_len(input: &[u8]) -> usize {
    let mut encoder = Encoder::new();
    let mut len = 0;
    while encoder.next(input).is_some() {
        len += 1;
    }
    len
}

/// Encode a body without a delimiter. Append zero when using stream framing.
/// Output is unchanged on insufficient capacity. A terminal full 254-byte block
/// omits the optional empty block; decode also accepts that redundant empty block.
pub fn encode(input: &[u8], output: &mut [u8]) -> Result<usize, CobsError> {
    let len = encoded_len(input);
    if output.len() < len {
        return Err(CobsError::OutputTooSmall(BufferTooSmall {
            capacity: output.len(),
            required: len,
        }));
    }
    let mut encoder = Encoder::new();
    for slot in &mut output[..len] {
        *slot = encoder
            .next(input)
            .expect("encoded length was calculated with the same encoder");
    }
    Ok(len)
}

/// Validate an entire encoded body and return its decoded size. Excludes delimiters.
pub fn decoded_len(input: &[u8]) -> Result<usize, CobsError> {
    if input.is_empty() {
        return Err(CobsError::MalformedFrame);
    }
    let mut at = 0;
    let mut len = 0;
    while at < input.len() {
        let code = input[at];
        if code == 0 {
            return Err(CobsError::MalformedFrame);
        }
        at += 1;
        let count = usize::from(code - 1);
        if count > input.len() - at {
            return Err(CobsError::MalformedFrame);
        }
        if input[at..at + count].contains(&0) {
            return Err(CobsError::MalformedFrame);
        }
        at += count;
        len += count;
        if code != 255 && at < input.len() {
            len += 1;
        }
    }
    Ok(len)
}

/// Decode a body without its delimiter. Validation and capacity checking precede
/// all writes, so malformed/oversized input leaves output unchanged.
pub fn decode(input: &[u8], output: &mut [u8]) -> Result<usize, CobsError> {
    let len = decoded_len(input)?;
    if output.len() < len {
        return Err(CobsError::OutputTooSmall(BufferTooSmall {
            capacity: output.len(),
            required: len,
        }));
    }
    let mut at = 0;
    let mut written = 0;
    while at < input.len() {
        let code = input[at];
        let count = usize::from(code - 1);
        at += 1;
        output[written..written + count].copy_from_slice(&input[at..at + count]);
        at += count;
        written += count;
        if code != 255 && at < input.len() {
            output[written] = 0;
            written += 1;
        }
    }
    Ok(len)
}

#[derive(Clone, Copy)]
enum Stage {
    Code,
    Data { end: usize, skip_zero: bool },
    Done,
}

/// Small copyable cursor: packet preparation can run ahead without committing TX.
#[derive(Clone, Copy)]
pub(crate) struct Encoder {
    position: usize,
    stage: Stage,
}
impl Encoder {
    pub(crate) const fn new() -> Self {
        Self {
            position: 0,
            stage: Stage::Code,
        }
    }
    pub(crate) fn next(&mut self, input: &[u8]) -> Option<u8> {
        match self.stage {
            Stage::Done => None,
            Stage::Code => {
                let remaining = &input[self.position..];
                let count = remaining
                    .iter()
                    .take(254)
                    .take_while(|&&byte| byte != 0)
                    .count();
                let end = self.position + count;
                let skip_zero = count < 254 && end < input.len();
                if count == 0 {
                    self.after_block(input.len(), skip_zero);
                } else {
                    self.stage = Stage::Data { end, skip_zero };
                }
                Some((count + 1) as u8)
            }
            Stage::Data { end, skip_zero } => {
                let byte = input[self.position];
                self.position += 1;
                if self.position == end {
                    self.after_block(input.len(), skip_zero);
                }
                Some(byte)
            }
        }
    }
    fn after_block(&mut self, len: usize, skip_zero: bool) {
        if skip_zero {
            self.position += 1;
            // Even a trailing zero needs the next (possibly empty) code block.
            self.stage = Stage::Code;
        } else if self.position < len {
            self.stage = Stage::Code;
        } else {
            self.stage = Stage::Done;
        }
    }
}
