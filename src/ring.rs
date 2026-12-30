//! Rolling buffer of still-compressed Opus packets in one contiguous allocation.
use std::collections::VecDeque;

const HEADER: usize = 16;
const MAX_BYTES: usize = 16 << 20;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Packet<'a> {
    pub seq: u16,
    pub ssrc: u32,
    /// Sender's 48 kHz sample clock.
    pub ts: u32,
    /// Arrival time, ms since the bot joined.
    pub at: u32,
    pub data: &'a [u8],
}

pub struct Ring {
    buf: VecDeque<u8>,
    keep_ms: u32,
}

impl Ring {
    pub fn new(keep_ms: u32) -> Self {
        Self { buf: VecDeque::new(), keep_ms }
    }

    pub fn push(&mut self, p: Packet) {
        while let Some((len, at)) = self.front() {
            if p.at.saturating_sub(at) <= self.keep_ms && self.buf.len() < MAX_BYTES {
                break;
            }
            self.buf.drain(..HEADER + len);
        }
        let mut h = [0; HEADER];
        h[..2].copy_from_slice(&(p.data.len() as u16).to_le_bytes());
        h[2..4].copy_from_slice(&p.seq.to_le_bytes());
        h[4..8].copy_from_slice(&p.ssrc.to_le_bytes());
        h[8..12].copy_from_slice(&p.ts.to_le_bytes());
        h[12..].copy_from_slice(&p.at.to_le_bytes());
        self.buf.extend(h);
        self.buf.extend(p.data);
    }

    fn front(&self) -> Option<(usize, u32)> {
        let b = |i: usize| self.buf.get(i).copied();
        Some((
            u16::from_le_bytes([b(0)?, b(1)?]) as usize,
            u32::from_le_bytes([b(12)?, b(13)?, b(14)?, b(15)?]),
        ))
    }

    /// Copy of everything that arrived at or after `since`.
    pub fn snapshot(&mut self, since: u32) -> Vec<u8> {
        let all = &*self.buf.make_contiguous();
        let skip: usize = packets(all).take_while(|p| p.at < since).map(|p| HEADER + p.data.len()).sum();
        all[skip..].to_vec()
    }

    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self.buf.capacity()
    }
}

pub fn packets(mut b: &[u8]) -> impl Iterator<Item = Packet<'_>> {
    std::iter::from_fn(move || {
        let (h, rest) = b.split_first_chunk::<HEADER>()?;
        let u32_at = |i: usize| u32::from_le_bytes([h[i], h[i + 1], h[i + 2], h[i + 3]]);
        let (data, rest) = rest.split_at(u16::from_le_bytes([h[0], h[1]]) as usize);
        b = rest;
        Some(Packet { seq: u16::from_le_bytes([h[2], h[3]]), ssrc: u32_at(4), ts: u32_at(8), at: u32_at(12), data })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_old_and_survives_wraparound() {
        let mut r = Ring::new(1000);
        for i in 0..10_000u32 {
            let data = vec![i as u8; 1 + (i % 200) as usize];
            r.push(Packet { seq: i as u16, ssrc: 7, ts: i * 960, at: i * 20, data: &data });
        }
        let snap = r.snapshot(0);
        let got: Vec<_> = packets(&snap).collect();
        assert_eq!(got.len(), 51);
        for (p, i) in got.iter().zip(9949u32..) {
            assert_eq!((p.at, p.ts, p.seq, p.ssrc), (i * 20, i * 960, i as u16, 7));
            assert!(p.data.len() == 1 + (i % 200) as usize && p.data.iter().all(|&b| b == i as u8));
        }
        assert_eq!(packets(&r.snapshot(9_990 * 20)).count(), 10);
        assert!(r.bytes() < 64 << 10);
    }
}
