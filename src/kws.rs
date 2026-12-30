//! "Clip that" detection: one thread, asleep unless somebody is making noise.
use opus2::{Channels, Decoder};
use sherpa_onnx::{KeywordSpotter, KeywordSpotterConfig, OnlineStream};
use std::collections::HashMap;
use std::path::Path;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::UnboundedSender;

const RATE: i32 = 16_000;
const KEYWORDS: &str = "\u{2581}C LI P \u{2581}THAT @clip_that\n\u{2581}C LI P \u{2581}IT @clip_it\n\u{2581}C LI P \u{2581}THIS @clip_this\n";
/// About -52 dBFS: below this it's a noisy open mic, not speech.
const QUIET: f32 = 0.0025;
const HANG: Duration = Duration::from_millis(400);
/// Sound from just before it got loud (200 ms). Words start quietly, the "c" in "clip" especially.
const PRE_ROLL: usize = 3_200;
/// Silence fed to a fresh stream (500 ms). The model misses a phrase that starts cold.
const LEAD_IN: usize = 8_000;

pub struct Heard {
    pub room: u64,
    pub ssrc: u32,
    pub opus: Box<[u8]>,
}

struct Voice {
    decoder: Decoder,
    stream: Option<OnlineStream>,
    before: Vec<f32>,
    loud: Instant,
    last: Instant,
}

/// Starts the listener. Hits come out of `hits` as (room, ssrc).
pub fn start(dir: &Path, hits: UnboundedSender<(u64, u32)>) -> Option<SyncSender<Heard>> {
    let file = |part: &str| {
        let p = dir.join(format!("{part}-epoch-12-avg-2-chunk-16-left-64.int8.onnx"));
        p.exists().then(|| p.to_string_lossy().into_owned())
    };
    let mut c = KeywordSpotterConfig::default();
    c.model_config.transducer.encoder = Some(file("encoder")?);
    c.model_config.transducer.decoder = Some(file("decoder")?);
    c.model_config.transducer.joiner = Some(file("joiner")?);
    c.model_config.tokens = Some(dir.join("tokens.txt").to_string_lossy().into_owned());
    c.model_config.num_threads = 1;
    c.keywords_buf = Some(KEYWORDS.into());
    let env = |k: &str, d: f32| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
    c.keywords_threshold = env("KWS_THRESHOLD", 0.25);
    c.keywords_score = env("KWS_BOOST", 1.0);
    let spotter = KeywordSpotter::create(&c)?;
    let (tx, rx) = sync_channel(1024);
    std::thread::Builder::new().name("keywords".into()).spawn(move || run(&spotter, &rx, &hits)).ok()?;
    Some(tx)
}

fn run(kws: &KeywordSpotter, rx: &Receiver<Heard>, hits: &UnboundedSender<(u64, u32)>) {
    let mut voices: HashMap<(u64, u32), Voice> = HashMap::new();
    let mut pcm = [0f32; 1920];
    loop {
        let msg = if voices.is_empty() {
            rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
        } else {
            rx.recv_timeout(Duration::from_millis(200))
        };
        let now = Instant::now();
        match msg {
            Err(RecvTimeoutError::Disconnected) => return,
            Err(RecvTimeoutError::Timeout) => {}
            Ok(h) => {
                let key = (h.room, h.ssrc);
                let v = match voices.entry(key) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let Ok(decoder) = Decoder::new(RATE as u32, Channels::Mono) else { continue };
                        e.insert(Voice { decoder, stream: None, before: Vec::new(), loud: now, last: now })
                    }
                };
                v.last = now;
                let Ok(n) = v.decoder.decode_float(&h.opus, &mut pcm, false) else { continue };
                let rms = (pcm[..n].iter().map(|s| s * s).sum::<f32>() / n.max(1) as f32).sqrt();
                if rms > QUIET {
                    v.loud = now;
                    if v.stream.is_none() {
                        let s = kws.create_stream();
                        s.accept_waveform(RATE, &[0.0; LEAD_IN]);
                        s.accept_waveform(RATE, &v.before);
                        v.before.clear();
                        v.stream = Some(s);
                    }
                }
                if v.stream.is_none() {
                    v.before.extend(&pcm[..n]);
                    let extra = v.before.len().saturating_sub(PRE_ROLL);
                    v.before.drain(..extra);
                }
                if let Some(s) = &v.stream {
                    s.accept_waveform(RATE, &pcm[..n]);
                    if decode(kws, s) {
                        let _ = hits.send(key);
                    }
                }
            }
        }
        voices.retain(|&key, v| {
            if now - v.loud > HANG
                && let Some(s) = v.stream.take()
            {
                // Silence pushes the final word through the model's look-ahead.
                s.accept_waveform(RATE, &[0.0; 12_800]);
                if decode(kws, &s) {
                    let _ = hits.send(key);
                }
            }
            now - v.last < Duration::from_secs(5)
        });
    }
}

fn decode(kws: &KeywordSpotter, s: &OnlineStream) -> bool {
    let mut hit = false;
    while kws.is_ready(s) {
        kws.decode(s);
        if kws.get_result(s).is_some_and(|r| !r.keyword.is_empty()) {
            kws.reset(s);
            hit = true;
        }
    }
    hit
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cpu_ms() -> f64 {
        let s = std::fs::read_to_string("/proc/self/stat").unwrap();
        let f: Vec<&str> = s.rsplit(") ").next().unwrap().split(' ').collect();
        (f[11].parse::<f64>().unwrap() + f[12].parse::<f64>().unwrap()) * 10.0
    }

    /// WAVS=dir of 48 kHz mono 16-bit wavs. Plays each through real Opus, paced FAST times real time.
    #[test]
    #[ignore = "needs WAVS"]
    fn wavs() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let kws = start(Path::new(&std::env::var("KWS_DIR").unwrap()), tx).unwrap();
        let mut files: Vec<_> = std::fs::read_dir(std::env::var("WAVS").unwrap()).unwrap().map(|f| f.unwrap().path()).collect();
        files.sort();
        let (cpu, mut audio) = (cpu_ms(), 0.0);
        for (i, f) in files.iter().enumerate() {
            let b = std::fs::read(f).unwrap();
            let pcm: Vec<f32> = b[44..].chunks_exact(2).map(|c| i16::from_le_bytes([c[0], c[1]]) as f32 / 32768.0).collect();
            audio += pcm.len() as f64 / 48e3;
            for opus in crate::mix::tests::encode(&pcm) {
                kws.send(Heard { room: 1, ssrc: i as u32, opus: opus.into() }).unwrap();
            }
        }
        std::thread::sleep(Duration::from_secs(10)); // let the listener catch up
        let mut count = vec![0; files.len()];
        while let Ok((_, s)) = rx.try_recv() {
            count[s as usize] += 1;
        }
        files.iter().zip(&count).for_each(|(f, c)| println!("{c} {}", f.file_name().unwrap().to_string_lossy()));
        println!("{audio:.0}s audio, {:.0} ms CPU including test encoding", cpu_ms() - cpu);
    }
}
