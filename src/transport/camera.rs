//! RFC 6184 H.264 reassembly for one remote camera SSRC, rebuilding the
//! four-byte Annex B prefixes that DAVE authenticates.
use std::collections::BTreeMap;
use tokio::time::{Duration, Instant};

/// How long a sequence gap may wait for reordered packets before it counts as loss.
const REORDER: Duration = Duration::from_millis(100);
const MAX_BYTES: usize = 2 * 1024 * 1024;
/// The browser's video IPC payload limit.
const MAX_FRAME: usize = 1024 * 1024;
/// Per-packet accounting so padding-only packets are bounded too.
const OVERHEAD: usize = 64;

struct Packet {
    timestamp: u32,
    marker: bool,
    payload: Vec<u8>,
}

/// A reassembled access unit, still DAVE encrypted, with a 90 kHz timestamp
/// extended across wraps.
pub(super) struct Frame {
    pub timestamp: u64,
    pub keyframe: bool,
    pub data: Vec<u8>,
}

pub(super) struct Camera {
    pub user: u64,
    /// Unselected simulcast layers of this camera.
    pub layers: Vec<u32>,
    /// The browser has received a frame from this stream.
    pub started: bool,
    /// Frames are dropped until a keyframe arrives.
    pub waiting: bool,
    requested: Option<Instant>,
    packets: BTreeMap<u64, Packet>,
    bytes: usize,
    highest: Option<u64>,
    /// First sequence of the next frame, unknown until a frame boundary is seen.
    next: Option<u64>,
    gap: Option<Instant>,
    timestamp: Option<u64>,
}

impl Camera {
    pub fn new(user: u64, layers: Vec<u32>) -> Self {
        Self {
            user,
            layers,
            started: false,
            waiting: true,
            requested: None,
            packets: BTreeMap::new(),
            bytes: 0,
            highest: None,
            next: None,
            gap: None,
            timestamp: None,
        }
    }

    pub fn push(&mut self, sequence: u16, timestamp: u32, marker: bool, payload: &[u8]) {
        let sequence = match self.highest {
            Some(highest) => {
                highest.wrapping_add_signed(i64::from(sequence.wrapping_sub(highest as u16) as i16))
            }
            None => 1 << 32 | u64::from(sequence),
        };
        self.highest = self.highest.max(Some(sequence));
        if self.next.is_some_and(|next| sequence < next) || self.packets.contains_key(&sequence) {
            return;
        }
        if self.bytes + payload.len() + OVERHEAD > MAX_BYTES {
            self.discard(u64::MAX);
            self.next = None;
            self.waiting = true;
        }
        self.bytes += payload.len() + OVERHEAD;
        let payload = payload.to_vec();
        let packet = Packet {
            timestamp,
            marker,
            payload,
        };
        self.packets.insert(sequence, packet);
    }

    /// The next complete frame in sequence order. A gap that outlives the
    /// reorder window drops the frame and waits for a keyframe.
    pub fn pop(&mut self, now: Instant) -> Option<Frame> {
        loop {
            let next = match self.next {
                Some(next) => next,
                None => {
                    // A keyframe starts with its SPS. Otherwise a frame starts after a marker.
                    let start = self.packets.iter().find_map(|(&sequence, packet)| {
                        if sps(&packet.payload) {
                            Some(sequence)
                        } else {
                            packet.marker.then_some(sequence + 1)
                        }
                    })?;
                    self.discard(start);
                    self.next = Some(start);
                    start
                }
            };
            let mut missing = next;
            let mut last = None;
            for (&sequence, packet) in self.packets.range(next..) {
                if sequence != missing {
                    break;
                }
                if packet.marker {
                    last = Some(sequence);
                    break;
                }
                missing += 1;
            }
            if let Some(last) = last {
                self.gap = None;
                self.next = Some(last + 1);
                let rest = self.packets.split_off(&(last + 1));
                let packets = std::mem::replace(&mut self.packets, rest);
                self.bytes -= packets
                    .values()
                    .map(|p| p.payload.len() + OVERHEAD)
                    .sum::<usize>();
                match assemble(packets.values()) {
                    Some((timestamp, keyframe, data)) if keyframe || !self.waiting => {
                        self.waiting = false;
                        let timestamp = self.extend(timestamp);
                        return Some(Frame {
                            timestamp,
                            keyframe,
                            data,
                        });
                    }
                    Some(_) => {}
                    None => self.waiting = true,
                }
                continue;
            }
            if self.packets.range(missing..).next().is_none() {
                self.gap = None;
                return None;
            }
            if now.duration_since(*self.gap.get_or_insert(now)) < REORDER {
                return None;
            }
            self.gap = None;
            self.waiting = true;
            self.discard(missing);
            self.next = None;
        }
    }

    /// Whether to send a picture loss indication now, at most twice a second.
    pub fn request_keyframe(&mut self, now: Instant) -> bool {
        let due = self.waiting
            && self
                .requested
                .is_none_or(|at| now.duration_since(at) >= Duration::from_millis(500));
        if due {
            self.requested = Some(now);
        }
        due
    }

    fn discard(&mut self, below: u64) {
        let kept = self.packets.split_off(&below);
        for packet in std::mem::replace(&mut self.packets, kept).values() {
            self.bytes -= packet.payload.len() + OVERHEAD;
        }
    }

    fn extend(&mut self, timestamp: u32) -> u64 {
        let extended = match self.timestamp {
            Some(previous) => previous
                .wrapping_add_signed(i64::from(timestamp.wrapping_sub(previous as u32) as i32)),
            None => 1 << 32 | u64::from(timestamp),
        };
        self.timestamp = Some(extended);
        extended
    }
}

fn sps(payload: &[u8]) -> bool {
    match payload.first().map(|header| header & 31) {
        Some(7) => true,
        Some(24) => payload.get(3).is_some_and(|header| header & 31 == 7),
        _ => false,
    }
}

/// Single NAL units, STAP-A and FU-A in order. Padding-only packets carry no payload.
fn assemble<'a>(packets: impl Iterator<Item = &'a Packet>) -> Option<(u32, bool, Vec<u8>)> {
    let mut timestamp = None;
    let mut keyframe = false;
    let mut fragment = false;
    let mut data = Vec::new();
    let mut nal = |data: &mut Vec<u8>, header: u8, body: &[u8]| {
        keyframe |= header & 31 == 5;
        data.extend_from_slice(&[0, 0, 0, 1, header]);
        data.extend_from_slice(body);
    };
    for packet in packets.filter(|packet| !packet.payload.is_empty()) {
        if *timestamp.get_or_insert(packet.timestamp) != packet.timestamp {
            return None;
        }
        let (&header, body) = packet.payload.split_first()?;
        match header & 31 {
            1..=23 if !fragment => nal(&mut data, header, body),
            24 if !fragment => {
                let mut rest = body;
                while !rest.is_empty() {
                    let size = usize::from(u16::from_be_bytes([rest[0], *rest.get(1)?]));
                    let (&header, body) = rest.get(2..2 + size)?.split_first()?;
                    nal(&mut data, header, body);
                    rest = &rest[2 + size..];
                }
            }
            28 => {
                let (&fu, body) = body.split_first()?;
                if fu & 0x80 != 0 {
                    if fragment {
                        return None;
                    }
                    nal(&mut data, header & 0xe0 | fu & 31, body);
                    fragment = true;
                } else if fragment {
                    data.extend_from_slice(body);
                } else {
                    return None;
                }
                fragment &= fu & 0x40 == 0;
            }
            _ => return None,
        }
        if data.len() > MAX_FRAME {
            return None;
        }
    }
    (!fragment && !data.is_empty()).then(|| (timestamp.unwrap(), keyframe, data))
}
