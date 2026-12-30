//! Turns a snapshot of packets into one mixed Ogg Opus file, 20 ms at a time.
use crate::ring::{Packet, packets};
use ogg::{PacketWriteEndInfo, PacketWriter};
use opus2::{Application, Bitrate, Channels, Decoder, Encoder};
use std::collections::HashMap;

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const RATE: u32 = 48_000;
const FRAME: usize = 960;
/// Longest Opus packet: 120 ms.
const MAX_FRAME: usize = 5760;

/// Mix what arrived in `start..end` (ms). `trim` drops dead air at the front.
/// Returns `None` if nobody spoke.
pub fn render(snapshot: &[u8], mut start: u32, end: u32, trim: bool) -> Res<Option<Vec<u8>>> {
    let mut by_ssrc: HashMap<u32, Vec<Packet>> = HashMap::new();
    for p in packets(snapshot).filter(|p| (start..end).contains(&p.at)) {
        by_ssrc.entry(p.ssrc).or_default().push(p);
    }
    let Some(first) = by_ssrc.values().map(|v| v[0].at).min() else { return Ok(None) };
    if trim {
        start = start.max(first.saturating_sub(300));
    }

    // (position in samples, speaker, packet or None if lost)
    let mut items: Vec<(i64, usize, Option<&[u8]>)> = Vec::new();
    for (who, list) in by_ssrc.values_mut().enumerate() {
        let base = list[0].seq;
        list.sort_by_key(|p| p.seq.wrapping_sub(base) as i16);
        list.dedup_by_key(|p| p.seq);
        let mut prev: Option<(Packet, i64)> = None;
        for &p in list.iter() {
            let arrived = (p.at - start.min(p.at)) as i64 * 48;
            let pos = match prev {
                None => arrived,
                Some((q, at)) => {
                    let step = p.ts.wrapping_sub(q.ts) as i32 as i64;
                    let lost = p.seq.wrapping_sub(q.seq) as i64 - 1;
                    // Trust the sender's clock unless it disagrees with reality (some clients
                    // pause it while silent).
                    let pos = if (at + step - arrived).abs() < 48 * 250 { at + step } else { arrived }
                        .max(at + FRAME as i64);
                    if (1..=5).contains(&lost) && pos - at == (lost + 1) * FRAME as i64 {
                        items.extend((1..=lost).map(|i| (at + i * FRAME as i64, who, None)));
                    }
                    pos
                }
            };
            items.push((pos, who, Some(p.data)));
            prev = Some((p, pos));
        }
    }
    items.sort_by_key(|i| i.0); // stable: each speaker stays in order

    let mut decoders = (0..by_ssrc.len()).map(|_| Decoder::new(RATE, Channels::Mono)).collect::<Result<Vec<_>, _>>()?;
    let mut out = Out::new((end - start) as u64 * 48)?;
    let mut pcm = [0f32; MAX_FRAME];
    for (pos, who, data) in items {
        out.flush_to(pos as u64)?;
        let n = match data {
            Some(d) => decoders[who].decode_float(d, &mut pcm, false),
            None => decoders[who].decode_float(&[], &mut pcm[..FRAME], false),
        };
        if let Ok(n) = n {
            out.add(pos as u64, &pcm[..n]);
        }
    }
    out.finish().map(Some)
}

struct Out {
    enc: Encoder,
    ogg: PacketWriter<'static, Vec<u8>>,
    /// Samples from `done` onwards that may still change.
    pending: Vec<f32>,
    done: u64,
    total: u64,
    skip: u64,
}

impl Out {
    fn new(total: u64) -> Res<Self> {
        let mut enc = Encoder::new(RATE, Channels::Mono, Application::Audio)?;
        enc.set_bitrate(Bitrate::Bits(64_000))?;
        let skip = enc.get_lookahead()? as u64;
        let mut ogg = PacketWriter::new(Vec::new());
        let mut head = b"OpusHead\x01\x01".to_vec();
        head.extend((skip as u16).to_le_bytes());
        head.extend(RATE.to_le_bytes());
        head.extend([0, 0, 0]);
        ogg.write_packet(head, 1, PacketWriteEndInfo::EndPage, 0)?;
        let mut tags = b"OpusTags".to_vec();
        tags.extend(13u32.to_le_bytes());
        tags.extend(b"voice-clipper");
        tags.extend(0u32.to_le_bytes());
        ogg.write_packet(tags, 1, PacketWriteEndInfo::EndPage, 0)?;
        Ok(Self { enc, ogg, pending: Vec::new(), done: 0, total, skip })
    }

    fn add(&mut self, pos: u64, pcm: &[f32]) {
        let at = (pos - self.done) as usize;
        if self.pending.len() < at + pcm.len() {
            self.pending.resize(at + pcm.len(), 0.0);
        }
        self.pending[at..].iter_mut().zip(pcm).for_each(|(o, s)| *o += s);
    }

    /// Nothing before `pos` will change any more: encode it.
    fn flush_to(&mut self, pos: u64) -> Res<()> {
        let pos = pos.min(self.total + self.skip);
        while self.done + FRAME as u64 <= pos {
            self.frame(false)?;
        }
        Ok(())
    }

    fn frame(&mut self, last: bool) -> Res<()> {
        let mut f = [0f32; FRAME];
        let n = self.pending.len().min(FRAME);
        f.iter_mut().zip(self.pending.drain(..n)).for_each(|(o, s)| *o = limit(s));
        self.done += FRAME as u64;
        let end = if last {
            PacketWriteEndInfo::EndStream
        } else if self.done % RATE as u64 == 0 {
            PacketWriteEndInfo::EndPage
        } else {
            PacketWriteEndInfo::NormalPacket
        };
        let granule = if last { self.total + self.skip } else { self.done };
        self.ogg.write_packet(self.enc.encode_vec_float(&f, 1500)?, 1, end, granule)?;
        Ok(())
    }

    fn finish(mut self) -> Res<Vec<u8>> {
        let end = self.total + self.skip;
        while self.done + (FRAME as u64) < end {
            self.frame(false)?;
        }
        self.frame(true)?;
        Ok(self.ogg.into_inner())
    }
}

/// Untouched up to 0.7, then bends smoothly towards 1 so several people yelling can't clip.
fn limit(x: f32) -> f32 {
    let a = x.abs();
    if a <= 0.7 { x } else { (0.7 + 0.3 * ((a - 0.7) / 0.3).tanh()).copysign(x) }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::ring::Ring;

    pub fn tone(hz: f32, secs: f32) -> Vec<f32> {
        (0..(secs * 48e3) as usize).map(|i| 0.3 * (i as f32 * hz * std::f32::consts::TAU / 48e3).sin()).collect()
    }

    pub fn encode(pcm: &[f32]) -> Vec<Vec<u8>> {
        let mut e = Encoder::new(RATE, Channels::Mono, Application::Voip).unwrap();
        pcm.chunks_exact(FRAME).map(|c| e.encode_vec_float(c, 1500).unwrap()).collect()
    }

    fn decode(file: Vec<u8>) -> Vec<f32> {
        let mut r = ogg::PacketReader::new(std::io::Cursor::new(file));
        let head = r.read_packet().unwrap().unwrap().data;
        let skip = u16::from_le_bytes([head[10], head[11]]) as usize;
        r.read_packet().unwrap();
        let (mut d, mut out, mut end) = (Decoder::new(RATE, Channels::Mono).unwrap(), vec![], 0);
        while let Some(p) = r.read_packet().unwrap() {
            let mut b = [0f32; MAX_FRAME];
            let n = d.decode_float(&p.data, &mut b, false).unwrap();
            out.extend(&b[..n]);
            end = p.absgp_page() as usize;
        }
        out[skip..end].to_vec()
    }

    fn power(x: &[f32], hz: f32) -> f32 {
        let (mut a, mut b) = (0.0, 0.0);
        for (i, s) in x.iter().enumerate() {
            let t = i as f32 * hz * std::f32::consts::TAU / 48e3;
            a += s * t.sin();
            b += s * t.cos();
        }
        2.0 * a.hypot(b) / x.len() as f32
    }

    #[test]
    fn places_speakers_reorders_and_conceals_loss() {
        let mut r = Ring::new(60_000);
        let mut all = vec![];
        // A talks 1.0-3.0 s; B 2.0-3.0 s, then pauses its clock and talks again 5.0-6.0 s.
        for (i, d) in encode(&tone(440.0, 2.0)).into_iter().enumerate() {
            all.push((1000 + i as u32 * 20 + (i as u32 % 3) * 9, 1, 65_500u16.wrapping_add(i as u16), i as u32 * 960, d));
        }
        for (i, d) in encode(&tone(1000.0, 2.0)).into_iter().enumerate() {
            let at = 2000 + i as u32 * 20 + if i >= 50 { 2000 } else { 0 };
            if i % 10 != 5 {
                all.push((at, 2, i as u16, (u32::MAX - 5000).wrapping_add(i as u32 * 960), d));
            }
        }
        all.sort_by_key(|p| p.0);
        all.swap(20, 21); // out of order on the wire
        for (at, ssrc, seq, ts, d) in &all {
            r.push(Packet { seq: *seq, ssrc: *ssrc, ts: *ts, at: *at, data: d });
        }
        let x = decode(render(&r.snapshot(0), 0, 7000, false).unwrap().unwrap());
        assert_eq!(x.len(), 7 * 48_000);
        let at = |a: f32, b: f32| &x[(a * 48e3) as usize..(b * 48e3) as usize];
        assert!(power(at(0.1, 0.9), 440.0) < 0.01);
        for (a, b, f440, f1000) in [(1.2, 1.9, 0.3, 0.0), (2.2, 2.9, 0.3, 0.3), (3.2, 4.9, 0.0, 0.0), (5.2, 5.9, 0.0, 0.3), (6.2, 6.9, 0.0, 0.0)] {
            assert!((power(at(a, b), 440.0) - f440).abs() < 0.05, "440 {a}: {}", power(at(a, b), 440.0));
            assert!((power(at(a, b), 1000.0) - f1000).abs() < 0.07, "1000 {a}: {}", power(at(a, b), 1000.0));
        }
        let trimmed = decode(render(&r.snapshot(0), 0, 7000, true).unwrap().unwrap());
        assert_eq!(trimmed.len(), 6300 * 48);
        assert!(render(&[], 0, 1000, true).unwrap().is_none());
    }

    #[test]
    #[ignore = "timing"]
    fn bench_five_speakers() {
        let mut r = Ring::new(300_000);
        let d = encode(&tone(300.0, 1.0));
        for i in 0..15_000u32 {
            for s in 0..5 {
                r.push(Packet { seq: i as u16, ssrc: s, ts: i * 960, at: i * 20, data: &d[i as usize % 50] });
            }
        }
        for secs in [30u32, 300] {
            let t = std::time::Instant::now();
            let end = 300_000;
            let f = render(&r.snapshot(end - secs * 1000), end - secs * 1000, end, true).unwrap().unwrap();
            println!("{secs}s x5 speakers: {:?}, {} KB, ring {} KB", t.elapsed(), f.len() / 1000, r.bytes() / 1024);
        }
    }
}
