//! Transport-wide congestion control feedback for received media
//! (draft-holmer-rmcat-transport-wide-cc-extensions-01). Discord's SFU caps a
//! sender by its receivers' feedback, which Chrome receivers send only in this form.
use std::{collections::BTreeMap, time::Instant};

/// Received packets per feedback, which keeps the worst-case encoding within the MTU.
const PACKETS: usize = 128;
/// A feedback starts at most this many sequence numbers before the newest arrival.
const SPAN: i64 = 1 << 14;

pub(super) struct Twcc {
    origin: Instant,
    /// Arrival microseconds since `origin` by unwrapped transport sequence.
    arrivals: BTreeMap<i64, i64>,
    newest: Option<i64>,
    /// The first sequence of the next feedback. Earlier packets stay reported as lost.
    next: Option<i64>,
    media: u32,
    count: u8,
}

impl Twcc {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
            arrivals: BTreeMap::new(),
            newest: None,
            next: None,
            media: 0,
            count: 0,
        }
    }

    pub fn record(&mut self, sequence: u16, ssrc: u32, now: Instant) {
        let sequence = self.newest.map_or(i64::from(sequence), |newest| {
            newest + i64::from(sequence.wrapping_sub(newest as u16) as i16)
        });
        if self.next.is_some_and(|next| sequence < next) {
            return;
        }
        self.newest = Some(self.newest.map_or(sequence, |newest| newest.max(sequence)));
        self.media = ssrc;
        let arrival = now.duration_since(self.origin).as_micros() as i64;
        self.arrivals.entry(sequence).or_insert(arrival);
    }

    /// The next RTPFB transport-cc packet, or none once every arrival is reported.
    pub fn feedback(&mut self, sender: u32) -> Option<Vec<u8>> {
        let (&first, _) = self.arrivals.first_key_value()?;
        let (&last, _) = self.arrivals.last_key_value()?;
        if self.next.is_none() {
            eprintln!("Sending transport-wide congestion feedback");
        }
        let base = self.next.unwrap_or(first).max(last - SPAN);
        let (_, &start) = self.arrivals.range(base..).next()?;
        let reference = start / 64_000;
        let mut time = reference * 64_000;
        let mut symbols = Vec::new();
        let mut deltas = Vec::new();
        let mut end = base;
        for (&sequence, &arrival) in self.arrivals.range(base..).take(PACKETS) {
            // 250 µs ticks, rounded half away from zero like libwebrtc.
            let offset = arrival - time;
            let Ok(delta) = i16::try_from((offset + offset.signum() * 125) / 250) else {
                break;
            };
            time += i64::from(delta) * 250;
            symbols.resize((sequence - base) as usize, 0);
            match u8::try_from(delta) {
                Ok(delta) => {
                    symbols.push(1);
                    deltas.push(delta);
                }
                Err(_) => {
                    symbols.push(2);
                    deltas.extend(delta.to_be_bytes());
                }
            }
            end = sequence + 1;
        }
        self.arrivals = self.arrivals.split_off(&end);
        self.next = Some(end);
        let reference = reference as u32 & 0xff_ffff;
        let mut packet = vec![0x8f, 205, 0, 0];
        packet.extend(sender.to_be_bytes());
        packet.extend(self.media.to_be_bytes());
        packet.extend((base as u16).to_be_bytes());
        packet.extend((symbols.len() as u16).to_be_bytes());
        packet.extend((reference << 8 | u32::from(self.count)).to_be_bytes());
        self.count = self.count.wrapping_add(1);
        for chunk in chunks(&symbols) {
            packet.extend(chunk.to_be_bytes());
        }
        packet.extend(deltas);
        let padding = packet.len().next_multiple_of(4) - packet.len();
        if padding != 0 {
            packet[0] |= 32;
            packet.resize(packet.len() + padding - 1, 0);
            packet.push(padding as u8);
        }
        let words = packet.len() as u16 / 4 - 1;
        packet[2..4].copy_from_slice(&words.to_be_bytes());
        Some(packet)
    }
}

/// Run-length chunks for runs that fill a vector, otherwise one-bit vectors of
/// 14 symbols when no delta is large and two-bit vectors of seven.
fn chunks(mut symbols: &[u8]) -> Vec<u16> {
    let mut chunks = Vec::new();
    while let Some(&symbol) = symbols.first() {
        let run = symbols
            .iter()
            .take(8191)
            .take_while(|s| **s == symbol)
            .count();
        let wide = symbols.iter().take(14).any(|s| *s > 1);
        let capacity = if wide { 7 } else { 14 };
        if run >= capacity {
            chunks.push(u16::from(symbol) << 13 | run as u16);
            symbols = &symbols[run..];
            continue;
        }
        let (vector, rest) = symbols.split_at(capacity.min(symbols.len()));
        let chunk = vector.iter().enumerate().fold(0x8000, |chunk, (i, s)| {
            if wide {
                chunk | 0x4000 | u16::from(*s) << (12 - 2 * i)
            } else {
                chunk | u16::from(*s) << (13 - i)
            }
        });
        chunks.push(chunk);
        symbols = rest;
    }
    chunks
}
