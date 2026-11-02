//! What crosses the wire: length-prefixed frames, each carrying one postcard-encoded message.
//!
//! A session is one bidirectional stream. Each side sends its [`Hello`] first, then any number of
//! [`Envelope`]s. A side that refuses the session sends a last [`Message::Refused`], saying why.

use serde::{Deserialize, Serialize};

/// The protocol version both sides announce in their hello.
pub const PROTOCOL: u16 = 1;

/// Largest frame payload either side accepts, so a bad length cannot force a huge allocation.
pub const MAX_FRAME_LEN: usize = 64 * 1024;

const HEADER_LEN: usize = 4;

/// A channel as the other side sees it: its routes and their parameter names, never types.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ChannelSpec {
    /// The component's name.
    pub channel: String,
    /// Its signals, sorted by name.
    pub routes: Vec<RouteSig>,
}

/// One signal's name and parameter names, in declaration order.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct RouteSig {
    /// The signal's name.
    pub name: String,
    /// Its parameter names, in declaration order.
    pub params: Vec<String>,
}

/// What each side says first: the channels it needs from the peer and the ones it offers.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    /// Must equal [`PROTOCOL`] on both sides.
    pub protocol: u16,
    /// Contracts: remote components this side listens to.
    pub imports: Vec<ChannelSpec>,
    /// Local components whose signals this side can send.
    pub exports: Vec<ChannelSpec>,
}

/// One signal in transit. The payload is the arguments, postcard-encoded as a tuple.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    /// The emitting component's name.
    pub channel: String,
    /// The signal's name.
    pub route: String,
    /// The arguments, in declaration order.
    pub payload: Vec<u8>,
}

/// Everything a frame can carry.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Sent once by each side, before anything else.
    Hello(Hello),
    /// A signal.
    Signal(Envelope),
    /// Sent last by a side that refuses the session: why.
    Refused(String),
}

impl Message {
    /// Encode as one complete frame, length prefix included.
    pub fn to_frame(&self) -> Result<Vec<u8>, String> {
        let payload = postcard::to_allocvec(self).map_err(|error| error.to_string())?;
        encode_frame(&payload)
    }

    /// Decode one frame's payload, the bytes after the length prefix.
    pub fn from_payload(payload: &[u8]) -> Result<Self, String> {
        postcard::from_bytes(payload).map_err(|error| format!("unreadable message: {error}"))
    }
}

/// Encode `payload` as one frame.
pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, String> {
    if payload.len() > MAX_FRAME_LEN {
        return Err(format!(
            "frame of {} bytes exceeds the {MAX_FRAME_LEN}-byte limit",
            payload.len()
        ));
    }
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Reassembles frames from stream chunks, which can split or merge frames arbitrarily.
#[derive(Default)]
pub struct FrameDecoder {
    buffer: Vec<u8>,
}

impl FrameDecoder {
    /// Add a chunk and return the payload of every frame it completes.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, String> {
        self.buffer.extend_from_slice(chunk);

        let mut frames = Vec::new();
        let mut start = 0;
        while let Some(header) = self.buffer.get(start..start + HEADER_LEN) {
            let len = u32::from_be_bytes(header.try_into().unwrap()) as usize;
            if len > MAX_FRAME_LEN {
                self.buffer.clear();
                return Err(format!(
                    "frame of {len} bytes exceeds the {MAX_FRAME_LEN}-byte limit"
                ));
            }
            let Some(payload) = self
                .buffer
                .get(start + HEADER_LEN..start + HEADER_LEN + len)
            else {
                break;
            };
            frames.push(payload.to_vec());
            start += HEADER_LEN + len;
        }
        self.buffer.drain(..start);
        Ok(frames)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_big_endian_length_prefix() {
        assert_eq!(encode_frame(b"hello").unwrap(), b"\0\0\0\x05hello");
        assert_eq!(encode_frame(b"").unwrap(), b"\0\0\0\0");
    }

    #[test]
    fn decodes_several_frames_in_one_chunk() {
        let mut wire = encode_frame(b"one").unwrap();
        wire.extend(encode_frame(b"").unwrap());
        wire.extend(encode_frame(b"three").unwrap());

        let frames = FrameDecoder::default().push(&wire).unwrap();

        assert_eq!(frames, [b"one".to_vec(), vec![], b"three".to_vec()]);
    }

    #[test]
    fn decodes_frames_split_across_chunks() {
        let mut wire = encode_frame(b"hello").unwrap();
        wire.extend(encode_frame(b"world").unwrap());

        let mut decoder = FrameDecoder::default();
        let mut frames = Vec::new();
        for byte in &wire {
            frames.extend(decoder.push(std::slice::from_ref(byte)).unwrap());
        }

        assert_eq!(frames, [b"hello".to_vec(), b"world".to_vec()]);
    }

    #[test]
    fn rejects_oversized_frames() {
        assert!(encode_frame(&vec![0; MAX_FRAME_LEN + 1]).is_err());
        let header = ((MAX_FRAME_LEN + 1) as u32).to_be_bytes();
        assert!(FrameDecoder::default().push(&header).is_err());
    }

    #[test]
    fn a_message_survives_a_frame() {
        let message = Message::Hello(Hello {
            protocol: PROTOCOL,
            imports: vec![ChannelSpec {
                channel: "App".into(),
                routes: vec![RouteSig {
                    name: "completed".into(),
                    params: vec![],
                }],
            }],
            exports: vec![],
        });

        let frame = message.to_frame().unwrap();
        let payloads = FrameDecoder::default().push(&frame).unwrap();

        assert_eq!(payloads.len(), 1);
        assert_eq!(Message::from_payload(&payloads[0]).unwrap(), message);
    }

    #[test]
    fn a_message_too_large_for_one_frame_is_an_error() {
        let message = Message::Signal(Envelope {
            channel: "App".into(),
            route: "something_happened".into(),
            payload: vec![0; MAX_FRAME_LEN],
        });

        assert!(message.to_frame().is_err());
    }

    #[test]
    fn bytes_that_are_not_a_message_are_an_error() {
        assert!(Message::from_payload(&[0xff, 0xff, 0xff]).is_err());
    }
}
