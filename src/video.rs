//! Buffered H.264 from screenshares, and turning a stretch of it into an MP4.
use std::collections::{BTreeMap, VecDeque};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::process::Command;

const MAX_BYTES: usize = 48 << 20;
const START: [u8; 4] = [0, 0, 0, 1];
/// Discord takes 20 MiB; leave room for container overhead.
const TARGET: usize = 19_300_000;
const AUDIO_BPS: u64 = 96_000;

struct Frame {
    /// Arrival, on the room's clock (ms).
    at: u32,
    /// Sender's 90 kHz clock.
    ts: u32,
    key: bool,
    data: Box<[u8]>,
}

/// Rolling buffer of one person's screen, still compressed.
pub struct Video {
    frames: VecDeque<Frame>,
    bytes: usize,
    keep_ms: u32,
}

pub struct Clip {
    /// Room time of the first picture. A clip has to begin on a keyframe.
    pub start: u32,
    flv: Vec<u8>,
    /// The picture kept one size throughout, so it can be copied as is.
    uniform: bool,
}

impl Video {
    pub fn new(keep_ms: u32) -> Self {
        Self { frames: VecDeque::new(), bytes: 0, keep_ms }
    }

    pub fn push(&mut self, at: u32, ts: u32, data: Vec<u8>) {
        while let Some(f) = self.frames.front() {
            if at.saturating_sub(f.at) <= self.keep_ms && self.bytes < MAX_BYTES {
                break;
            }
            self.bytes -= f.data.len();
            self.frames.pop_front();
        }
        self.bytes += data.len();
        self.frames.push_back(Frame { at, ts, key: is_key(&data), data: data.into() });
    }

    /// Everything from the last keyframe at or before `from`. `None` if there was no picture then.
    pub fn clip(&self, from: u32) -> Option<Clip> {
        if self.frames.back()?.at < from {
            return None;
        }
        let first = self.frames.iter().rposition(|f| f.key && f.at <= from).or_else(|| self.frames.iter().position(|f| f.key))?;
        let mut flv = b"FLV\x01\x01\0\0\0\x09\0\0\0\0".to_vec();
        let (mut params, mut changes, mut last_ms, base) = (Vec::new(), 0, None, self.frames[first].ts);
        for f in self.frames.range(first..) {
            // Whole numbers of ms that always move forward.
            let ms = (f.ts.wrapping_sub(base) / 90).max(last_ms.map_or(0, |m| m + 1));
            last_ms = Some(ms);
            let nal = |kind| nals(&f.data).find(|n| n[0] & 31 == kind);
            if let (Some(sps), Some(pps)) = (nal(7), nal(8))
                && sps.len() >= 4
            {
                let mut c = vec![1, sps[1], sps[2], sps[3], 0xff, 0xe1];
                c.extend((sps.len() as u16).to_be_bytes());
                c.extend(sps);
                c.push(1);
                c.extend((pps.len() as u16).to_be_bytes());
                c.extend(pps);
                if c != params {
                    tag(&mut flv, ms, true, 0, &c);
                    params = c;
                    changes += 1;
                }
            }
            let mut body = Vec::with_capacity(f.data.len());
            for n in nals(&f.data) {
                body.extend((n.len() as u32).to_be_bytes());
                body.extend(n);
            }
            tag(&mut flv, ms, f.key, 1, &body);
        }
        (changes > 0).then_some(Clip { start: self.frames[first].at, flv, uniform: changes == 1 })
    }
}

fn tag(out: &mut Vec<u8>, ms: u32, key: bool, kind: u8, body: &[u8]) {
    let size = body.len() as u32 + 5;
    let t = ms.to_be_bytes();
    out.push(9);
    out.extend(&size.to_be_bytes()[1..]);
    out.extend([t[1], t[2], t[3], t[0], 0, 0, 0]);
    out.extend([if key { 0x17 } else { 0x27 }, kind, 0, 0, 0]);
    out.extend(body);
    out.extend((size + 11).to_be_bytes());
}

fn nals(b: &[u8]) -> impl Iterator<Item = &[u8]> {
    let next = |from: usize| b[from..].windows(3).position(|w| w == [0, 0, 1]).map(|i| from + i);
    let mut at = next(0).map(|i| i + 3);
    std::iter::from_fn(move || {
        loop {
            let start = at?;
            let end = next(start);
            at = end.map(|e| e + 3);
            let mut nal = &b[start..end.unwrap_or(b.len())];
            if end.is_some() && nal.last() == Some(&0) {
                nal = &nal[..nal.len() - 1]; // first byte of a four-byte start code
            }
            if !nal.is_empty() {
                return Some(nal);
            }
        }
    })
}

pub fn is_key(annex_b: &[u8]) -> bool {
    nals(annex_b).any(|n| n[0] & 31 == 5)
}

/// Encode a clip as MP4 with the call's audio. The picture is copied untouched unless it wouldn't fit.
pub async fn mp4(clip: &Clip, voice: Option<&[u8]>, len_ms: u32) -> std::io::Result<Vec<u8>> {
    let dir = std::env::temp_dir().join(format!("clip-{:016x}", rand::random::<u64>()));
    tokio::fs::create_dir(&dir).await?;
    let run = async {
        tokio::fs::write(dir.join("in.flv"), &clip.flv).await?;
        let mut c = Command::new("nice");
        c.current_dir(&dir).kill_on_drop(true).stdin(Stdio::null()).args(["ffmpeg", "-v", "error", "-i", "in.flv"]);
        if let Some(v) = voice {
            tokio::fs::write(dir.join("voice.ogg"), v).await?;
            c.args(["-i", "voice.ogg", "-map", "0:v", "-map", "1:a", "-c:a", "aac", "-b:a", "96k"]);
        }
        let ms = len_ms.max(1) as u64;
        if clip.uniform && clip.flv.len() as u64 + ms * AUDIO_BPS / 8000 <= TARGET as u64 {
            c.args(["-c:v", "copy"]);
        } else {
            let kbps = (TARGET as u64 * 8 / ms).saturating_sub(AUDIO_BPS / 1000).clamp(100, 5000);
            let (rate, max, buf) = (format!("{kbps}k"), format!("{}k", kbps * 11 / 10), format!("{}k", kbps * 2));
            c.args(["-vf", "scale=1280:720:force_original_aspect_ratio=decrease:force_divisible_by=2,fps=30", "-threads", "4"]);
            c.args(["-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p", "-b:v", &rate, "-maxrate", &max, "-bufsize", &buf]);
        }
        c.args(["-t", &format!("{:.3}", ms as f64 / 1e3), "-movflags", "+faststart", "out.mp4"]);
        let out = tokio::time::timeout(Duration::from_secs(120), c.output()).await??;
        if !out.status.success() {
            return Err(std::io::Error::other(String::from_utf8_lossy(&out.stderr).into_owned()));
        }
        tokio::fs::read(dir.join("out.mp4")).await
    };
    let res = run.await;
    let _ = tokio::fs::remove_dir_all(&dir).await;
    res
}

/// RFC 6184 payloads of one picture to Annex B with long start codes, which is the form DAVE signs.
pub fn depacketize(payloads: &[Vec<u8>]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(payloads.iter().map(|p| p.len() + 4).sum());
    let mut fragment = false;
    for p in payloads.iter().filter(|p| !p.is_empty()) {
        match p[0] & 31 {
            1..=23 => {
                out.extend(START);
                out.extend(p);
            }
            24 => {
                let mut b = &p[1..];
                while let Some((n, rest)) = b.split_first_chunk::<2>() {
                    let (nal, rest) = rest.split_at_checked(u16::from_be_bytes(*n) as usize)?;
                    out.extend(START);
                    out.extend(nal);
                    b = rest;
                }
            }
            28 => {
                let head = *p.get(1)?;
                if head & 0x80 != 0 {
                    out.extend(START);
                    out.push(p[0] & 0xe0 | head & 31);
                } else if !fragment {
                    return None;
                }
                fragment = head & 0x40 == 0;
                out.extend(&p[2..]);
            }
            _ => return None,
        }
    }
    (!out.is_empty() && !fragment).then_some(out)
}

struct Part {
    ts: u32,
    marker: bool,
    payload: Vec<u8>,
}

#[derive(Debug, PartialEq)]
pub enum Got {
    Frame(u32, Vec<Vec<u8>>),
    /// Packets never came. Pictures are garbage until the next keyframe.
    Lost,
}

/// Puts RTP packets back in order and splits them into pictures.
#[derive(Default)]
pub struct Assembler {
    parts: BTreeMap<u64, Part>,
    first: u64,
    /// Everything from `first` up to here is present and holds no marker.
    cursor: u64,
    high: u64,
    stuck: Option<Instant>,
}

impl Assembler {
    pub fn push(&mut self, seq: u16, ts: u32, marker: bool, payload: Vec<u8>) {
        if self.high == 0 {
            self.high = 65_536 + seq as u64;
            (self.first, self.cursor) = (self.high, self.high);
        }
        let ext = self.high.saturating_add_signed(seq.wrapping_sub(self.high as u16) as i16 as i64);
        if ext >= self.cursor {
            self.high = self.high.max(ext);
            self.parts.insert(ext, Part { ts, marker, payload });
        }
    }

    pub fn pop(&mut self, now: Instant) -> Option<Got> {
        while let Some(p) = self.parts.get(&self.cursor) {
            self.cursor += 1;
            if p.marker {
                let ts = p.ts;
                let rest = self.parts.split_off(&self.cursor);
                let done = std::mem::replace(&mut self.parts, rest);
                self.first = self.cursor;
                self.stuck = None;
                return Some(Got::Frame(ts, done.into_values().map(|p| p.payload).collect()));
            }
        }
        if self.high < self.cursor {
            self.stuck = None;
            return None;
        }
        if now - *self.stuck.get_or_insert(now) < Duration::from_millis(300) {
            return None;
        }
        let end = *self.parts.range(self.cursor..).find(|(_, p)| p.marker)?.0;
        self.parts = self.parts.split_off(&(end + 1));
        (self.first, self.cursor, self.stuck) = (end + 1, end + 1, None);
        Some(Got::Lost)
    }

    /// Sequence numbers to ask for again.
    pub fn missing(&self) -> Vec<u16> {
        (self.cursor..self.high).filter(|s| !self.parts.contains_key(s)).take(64).map(|s| s as u16).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reorders_wraps_and_gives_up_on_lost_packets() {
        let (mut a, t) = (Assembler::default(), Instant::now());
        let push = |a: &mut Assembler, s: u16, ts, m| a.push(s, ts, m, vec![s as u8]);
        push(&mut a, 65_534, 1, false);
        push(&mut a, 0, 1, true);
        assert_eq!(a.pop(t), None);
        assert_eq!(a.missing(), [65_535]);
        push(&mut a, 65_535, 1, false);
        assert_eq!(a.pop(t), Some(Got::Frame(1, vec![vec![254], vec![255], vec![0]])));
        push(&mut a, 0, 1, true); // late duplicate
        assert_eq!(a.pop(t), None);
        push(&mut a, 2, 2, true);
        push(&mut a, 3, 3, true);
        assert_eq!(a.pop(t), None);
        assert_eq!(a.pop(t + Duration::from_millis(400)), Some(Got::Lost));
        assert_eq!(a.pop(t), Some(Got::Frame(3, vec![vec![3]])));
    }

    #[test]
    fn splits_nals_with_either_start_code() {
        let b = [0, 0, 0, 1, 7, 9, 0, 0, 1, 8, 1, 0, 0, 0, 1, 5, 3];
        assert_eq!(nals(&b).collect::<Vec<_>>(), [&[7, 9][..], &[8, 1], &[5, 3]]);
        assert!(is_key(&b) && !is_key(&b[..9]));
    }
}
