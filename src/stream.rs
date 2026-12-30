//! Watches Go Live streams with a second Discord account and buffers the picture.
//!
//! Gateway op 20 asks to watch. Discord answers with STREAM_CREATE and STREAM_SERVER_UPDATE, which
//! point at a separate voice server for that one stream. From there it's the normal voice protocol
//! with video switched on: RTP over UDP, DAVE on whole frames.
use crate::Room;
use crate::dave::{Dave, Reply};
use crate::video::{Assembler, Got, depacketize, is_key};
use aes_gcm::aead::{AeadInPlace, KeyInit};
use aes_gcm::{Aes256Gcm, Key};
use chacha20poly1305::XChaCha20Poly1305;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tracing::{debug, info, warn};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
type Failure = Box<dyn std::error::Error + Send + Sync>;

const GATEWAY: &str = "wss://gateway.discord.gg/?v=9&encoding=json";
const OPUS: u8 = 120;
const H264: u8 = 101;
const RTX: u8 = 102;
/// Clips can only start on a keyframe and Discord rarely sends one unasked.
const KEYFRAME_EVERY: Duration = Duration::from_secs(10);

/// Whose screens to watch, and where.
#[derive(Clone)]
pub struct Want {
    pub room: Arc<Room>,
    pub channel: u64,
    pub users: BTreeSet<u64>,
}

pub struct Screens {
    pub want: watch::Sender<Option<Want>>,
    me: Arc<AtomicU64>,
}

impl Screens {
    pub fn start(token: String) -> Self {
        Self::start_at(token, GATEWAY.into())
    }

    fn start_at(token: String, url: String) -> Self {
        let (want, rx) = watch::channel(None);
        let me = Arc::new(AtomicU64::new(0));
        tokio::spawn(run(token, url, rx, me.clone()));
        Self { want, me }
    }

    /// The watching account, or 0 before it has logged in.
    pub fn account(&self) -> u64 {
        self.me.load(Relaxed)
    }
}

async fn run(token: String, url: String, mut want: watch::Receiver<Option<Want>>, me: Arc<AtomicU64>) {
    let mut wait = 5;
    loop {
        let began = Instant::now();
        match session(&token, &url, &mut want, &me).await {
            Ok(()) => return,
            Err(e) => {
                let e = e.to_string();
                if e.contains("4004") {
                    return warn!("Discord rejected SCREEN_TOKEN, so screens won't be in clips");
                }
                wait = if began.elapsed() > Duration::from_secs(60) { 5 } else { (wait * 2).min(300) };
                warn!("screen account disconnected, retrying in {wait}s: {e}");
            }
        }
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
}

#[derive(Default)]
struct Watching {
    server: Option<(u64, u64)>,
    task: Option<tokio::task::AbortHandle>,
}

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some(t) = &self.task {
            t.abort();
        }
    }
}

fn id(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

async fn send(ws: &mut Ws, v: Value) -> Result<(), Failure> {
    Ok(ws.send(Message::text(v.to_string())).await?)
}

/// Next JSON or binary message; anything else is handled here.
async fn next(ws: &mut Ws) -> Result<Message, Failure> {
    loop {
        match ws.next().await.ok_or("connection ended")?? {
            Message::Close(c) => return Err(c.map_or("closed".into(), |c| format!("closed: {} {}", u16::from(c.code), c.reason)).into()),
            m @ (Message::Text(_) | Message::Binary(_)) => return Ok(m),
            _ => {}
        }
    }
}

async fn next_json(ws: &mut Ws) -> Result<Value, Failure> {
    loop {
        if let Message::Text(t) = next(ws).await? {
            return Ok(serde_json::from_str(&t)?);
        }
    }
}

/// One login. Returns `Ok` only when the program is shutting down.
async fn session(token: &str, url: &str, want: &mut watch::Receiver<Option<Want>>, me: &AtomicU64) -> Result<(), Failure> {
    let (mut ws, _) = timeout(Duration::from_secs(20), connect_async(url)).await??;
    let hello = timeout(Duration::from_secs(20), next_json(&mut ws)).await??;
    let mut beat = interval(Duration::from_millis(hello["d"]["heartbeat_interval"].as_u64().unwrap_or(41_250)));
    let mut identify = json!({"op": 2, "d": {
        "token": token,
        "properties": {"os": "linux", "browser": "voice-clipper", "device": "voice-clipper"},
    }});
    if token.starts_with("Bot ") {
        identify["d"]["intents"] = json!(1 | 1 << 7);
    }
    send(&mut ws, identify).await?;

    let (mut seq, mut acked, mut session_id) = (Value::Null, true, String::new());
    let mut asked: Option<(u64, u64)> = None;
    let mut joined = None;
    let mut removed = false;
    let mut streams: HashMap<u64, Watching> = HashMap::new();
    let (ended_tx, mut ended) = mpsc::unbounded_channel::<u64>();
    want.mark_changed();
    loop {
        tokio::select! {
            _ = beat.tick() => {
                if !std::mem::replace(&mut acked, false) {
                    return Err("no heartbeat reply".into());
                }
                send(&mut ws, json!({"op": 1, "d": seq})).await?;
            }
            user = ended.recv() => drop(user.and_then(|u| streams.remove(&u))),
            c = want.changed(), if !session_id.is_empty() => {
                if c.is_err() {
                    return Ok(());
                }
            }
            m = next_json(&mut ws) => {
                let m = m?;
                if !m["s"].is_null() {
                    seq = m["s"].clone();
                }
                let d = &m["d"];
                match m["op"].as_u64() {
                    Some(1) => send(&mut ws, json!({"op": 1, "d": seq})).await?,
                    Some(7) => return Err("asked to reconnect".into()),
                    Some(9) => return Err("session refused".into()),
                    Some(11) => acked = true,
                    Some(0) => {
                        // guild:<guild>:<channel>:<owner>
                        let owner = d["stream_key"].as_str().and_then(|k| k.rsplit(':').next()?.parse().ok()).unwrap_or(0);
                        match m["t"].as_str().unwrap_or("") {
                            "READY" => {
                                session_id = d["session_id"].as_str().unwrap_or("").into();
                                me.store(id(&d["user"]["id"]).ok_or("no user in READY")?, Relaxed);
                                info!("screen account ready as {}", d["user"]["username"]);
                            }
                            "VOICE_STATE_UPDATE" if id(&d["user_id"]) == Some(me.load(Relaxed)) && d["session_id"] == *session_id => {
                                joined = id(&d["channel_id"]);
                                if joined.is_none() && asked.take().is_some() {
                                    info!("screen account was removed from the call, leaving it out");
                                    removed = true;
                                    streams.clear();
                                }
                            }
                            "STREAM_CREATE" => {
                                if let (Some(w), Some(server)) = (streams.get_mut(&owner), id(&d["rtc_server_id"])) {
                                    w.server = Some((server, id(&d["rtc_channel_id"]).unwrap_or(server)));
                                }
                            }
                            "STREAM_SERVER_UPDATE" => {
                                let wanted = want.borrow().clone();
                                if let (Some(w), Some(wanted)) = (streams.get_mut(&owner), wanted)
                                    && let (Some((server, channel)), Some(host), Some(token)) = (w.server, d["endpoint"].as_str(), d["token"].as_str())
                                {
                                    let s = Stream {
                                        host: host.into(), token: token.into(), server, channel,
                                        session: session_id.clone(), me: me.load(Relaxed), owner, room: wanted.room,
                                    };
                                    let ended = ended_tx.clone();
                                    let task = tokio::spawn(async move {
                                        let e = s.watch().await.expect_err("only ends on failure");
                                        info!("stream from {owner} stopped: {e}");
                                        tokio::time::sleep(Duration::from_secs(3)).await;
                                        let _ = ended.send(owner); // watch again if they're still live
                                    });
                                    if let Some(old) = w.task.replace(task.abort_handle()) {
                                        old.abort();
                                    }
                                }
                            }
                            "STREAM_DELETE" => {
                                // Stay in the map: trying again waits until they go live again.
                                info!("stream from {owner} closed: {}", d["reason"]);
                                if let Some(w) = streams.get_mut(&owner) {
                                    *w = Watching::default();
                                }
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
        if session_id.is_empty() {
            continue;
        }

        // Bring Discord in line with what's wanted now.
        let target = want.borrow_and_update().clone();
        removed &= target.is_some();
        let target = target.filter(|_| !removed);
        let place = target.as_ref().map(|w| (w.room.id, w.channel));
        if place != asked {
            streams.clear();
            let guild = place.or(asked).map(|p| p.0.to_string());
            let channel = place.map(|p| p.1.to_string());
            asked = place;
            send(&mut ws, json!({"op": 4, "d": {"guild_id": guild, "channel_id": channel, "self_mute": true, "self_deaf": false, "self_video": false}})).await?;
        }
        let Some(w) = target.filter(|w| joined == Some(w.channel)) else { continue };
        let key = |u: u64| format!("guild:{}:{}:{u}", w.room.id, w.channel);
        for gone in streams.keys().copied().filter(|u| !w.users.contains(u)).collect::<Vec<_>>() {
            streams.remove(&gone);
            send(&mut ws, json!({"op": 19, "d": {"stream_key": key(gone)}})).await?;
        }
        for &u in &w.users {
            if !streams.contains_key(&u) {
                streams.insert(u, Watching::default());
                send(&mut ws, json!({"op": 20, "d": {"stream_key": key(u)}})).await?;
            }
        }
    }
}

struct Stream {
    host: String,
    token: String,
    server: u64,
    channel: u64,
    session: String,
    me: u64,
    owner: u64,
    room: Arc<Room>,
}

impl Stream {
    async fn watch(&self) -> Result<std::convert::Infallible, Failure> {
        let url = if self.host.starts_with("ws") { self.host.clone() } else { format!("wss://{}/?v=9", self.host) };
        let (mut ws, _) = timeout(Duration::from_secs(20), connect_async(url)).await??;
        send(&mut ws, json!({"op": 0, "d": {
            "server_id": self.server.to_string(), "channel_id": self.channel.to_string(), "user_id": self.me.to_string(),
            "session_id": self.session, "token": self.token, "video": true,
            "streams": [{"type": "screen", "rid": "100", "quality": 100}],
            "max_dave_protocol_version": Dave::MAX_VERSION,
        }})).await?;

        // The media session, which names the MLS group, is one less than the server.
        let mut dave = Dave::new(self.me, self.server - 1);
        dave.people.insert(self.owner);
        let udp = UdpSocket::bind("0.0.0.0:0").await?;
        let (mut link, mut ssrc, mut ack): (Option<Link>, u32, i64) = (None, 0, -1);
        let mut beat = interval(Duration::from_secs(3600));
        let mut keyframe = interval(KEYFRAME_EVERY);
        let mut rx = Receiver::default();
        let mut buf = vec![0u8; 2048];
        let handshake = tokio::time::sleep(Duration::from_secs(20));
        tokio::pin!(handshake);
        loop {
            let replies = tokio::select! {
                m = next(&mut ws) => match m? {
                    Message::Binary(b) => {
                        let (head, body) = b.split_first_chunk::<3>().ok_or("short binary message")?;
                        ack = u16::from_be_bytes([head[0], head[1]]) as i64;
                        dave.binary(head[2], body)
                    }
                    Message::Text(t) => {
                        let m: Value = serde_json::from_str(&t)?;
                        ack = m["seq"].as_i64().unwrap_or(ack);
                        let (op, d) = (m["op"].as_u64().unwrap_or(99), &m["d"]);
                        match op {
                            2 => {
                                ssrc = d["ssrc"].as_u64().ok_or("no ssrc")? as u32;
                                udp.connect((d["ip"].as_str().ok_or("no ip")?, d["port"].as_u64().ok_or("no port")? as u16)).await?;
                                let (ip, port) = discover(&udp, ssrc).await?;
                                let modes = d["modes"].as_array().ok_or("no modes")?;
                                let mode = ["aead_aes256_gcm_rtpsize", "aead_xchacha20_poly1305_rtpsize"]
                                    .into_iter().find(|m| modes.iter().any(|o| o == m)).ok_or("no known encryption mode")?;
                                send(&mut ws, json!({"op": 1, "d": {
                                    "protocol": "udp", "data": {"address": ip, "port": port, "mode": mode},
                                    "codecs": [
                                        {"name": "opus", "type": "audio", "priority": 1000, "payload_type": OPUS},
                                        {"name": "H264", "type": "video", "priority": 1000, "payload_type": H264, "rtx_payload_type": RTX, "encode": false, "decode": true},
                                    ],
                                }})).await?;
                                Ok(vec![])
                            }
                            4 => {
                                let key: Vec<u8> = serde_json::from_value(d["secret_key"].clone())?;
                                link = Some(Link::new(d["mode"].as_str().unwrap_or(""), &key, ssrc)?);
                                // Discord wants these before it will send anything.
                                send(&mut ws, json!({"op": 5, "d": {"speaking": 0, "delay": 0, "ssrc": ssrc}})).await?;
                                send(&mut ws, json!({"op": 12, "d": {"audio_ssrc": ssrc, "video_ssrc": 0, "rtx_ssrc": 0, "streams": []}})).await?;
                                send(&mut ws, json!({"op": 15, "d": {"any": 100}})).await?;
                                info!("watching the stream from {}", self.owner);
                                dave.begin(d["dave_protocol_version"].as_u64().unwrap_or(0) as u16)
                            }
                            8 => {
                                beat = interval(Duration::from_millis(d["heartbeat_interval"].as_f64().unwrap_or(13_750.0) as u64));
                                Ok(vec![])
                            }
                            11 => {
                                dave.people.extend(d["user_ids"].as_array().into_iter().flatten().filter_map(id));
                                Ok(vec![])
                            }
                            12 if id(&d["user_id"]) == Some(self.owner) => {
                                rx.announce(d);
                                Ok(vec![])
                            }
                            13 => {
                                id(&d["user_id"]).filter(|&u| u != self.me).map(|u| dave.people.remove(&u));
                                Ok(vec![])
                            }
                            _ => dave.json(op, d),
                        }
                    }
                    _ => Ok(vec![]),
                },
                _ = beat.tick() => {
                    send(&mut ws, json!({"op": 3, "d": {"t": self.room.now(), "seq_ack": ack}})).await?;
                    Ok(vec![])
                }
                _ = &mut handshake, if link.is_none() => return Err("handshake timed out".into()),
                _ = keyframe.tick(), if link.is_some() => {
                    rx.want_key = true;
                    Ok(vec![])
                }
                n = udp.recv(&mut buf), if link.is_some() => {
                    if let (Ok(n), Some(link)) = (n, &mut link) {
                        rx.packet(link, &mut dave, self, &mut buf[..n]);
                    }
                    Ok(vec![])
                }
            };
            match replies {
                Ok(list) => for r in list {
                    match r {
                        Reply::Json(v) => send(&mut ws, v).await?,
                        Reply::Binary(b) => ws.send(Message::binary(b)).await?,
                    }
                },
                Err(e) => debug!("stream encryption step ignored: {e}"),
            }
            if let Some(link) = &mut link {
                for p in rx.feedback(link) {
                    let _ = udp.send(&p).await;
                }
            }
        }
    }
}

/// Ask the voice server what our address looks like from outside.
async fn discover(udp: &UdpSocket, ssrc: u32) -> Result<(String, u16), Failure> {
    let mut b = [0u8; 74];
    b[..4].copy_from_slice(&[0, 1, 0, 70]);
    b[4..8].copy_from_slice(&ssrc.to_be_bytes());
    for _ in 0..4 {
        udp.send(&b).await?;
        let mut r = [0u8; 128];
        if let Ok(n) = timeout(Duration::from_secs(1), udp.recv(&mut r)).await
            && n? == 74
            && r[..2] == [0, 2]
        {
            let ip = r[8..72].split(|&c| c == 0).next().unwrap_or(&[]);
            return Ok((String::from_utf8(ip.to_vec())?, u16::from_be_bytes([r[72], r[73]])));
        }
    }
    Err("voice server didn't answer over UDP".into())
}

enum Cipher {
    Aes(Box<Aes256Gcm>),
    ChaCha(XChaCha20Poly1305),
}

/// Transport encryption, the layer under DAVE.
struct Link {
    cipher: Cipher,
    ssrc: u32,
    sent: u32,
}

struct Rtp {
    kind: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
}

impl Link {
    fn new(mode: &str, key: &[u8], ssrc: u32) -> Result<Self, Failure> {
        if key.len() != 32 {
            return Err("bad key length".into());
        }
        let cipher = match mode {
            "aead_aes256_gcm_rtpsize" => Cipher::Aes(Box::new(Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key)))),
            "aead_xchacha20_poly1305_rtpsize" => Cipher::ChaCha(XChaCha20Poly1305::new(key.into())),
            _ => return Err(format!("unknown encryption mode {mode}").into()),
        };
        Ok(Self { cipher, ssrc, sent: rand::random() })
    }

    fn open(&self, b: &mut [u8], clear: usize) -> Option<usize> {
        let end = b.len().checked_sub(20).filter(|&e| e >= clear)?;
        let (head, rest) = b.split_at_mut(clear);
        let (body, tail) = rest.split_at_mut(end - clear);
        let (tag, n) = tail.split_at(16);
        let mut nonce = [0; 24];
        nonce[..4].copy_from_slice(n);
        match &self.cipher {
            Cipher::Aes(c) => c.decrypt_in_place_detached(nonce[..12].into(), head, body, tag.into()),
            Cipher::ChaCha(c) => c.decrypt_in_place_detached(&nonce.into(), head, body, tag.into()),
        }.ok()?;
        Some(end)
    }

    fn seal(&mut self, mut b: Vec<u8>, clear: usize) -> Vec<u8> {
        self.sent = self.sent.wrapping_add(1);
        let mut nonce = [0; 24];
        nonce[..4].copy_from_slice(&self.sent.to_be_bytes());
        let (head, body) = b.split_at_mut(clear);
        let tag: [u8; 16] = match &self.cipher {
            Cipher::Aes(c) => c.encrypt_in_place_detached(nonce[..12].into(), head, body),
            Cipher::ChaCha(c) => c.encrypt_in_place_detached(&nonce.into(), head, body),
        }.expect("packet is far below the cipher's limit").into();
        b.extend(tag);
        b.extend(&nonce[..4]);
        b
    }

    /// Decrypt an RTP packet in place and return its header and payload.
    fn rtp<'a>(&self, b: &'a mut [u8]) -> Option<(Rtp, &'a [u8])> {
        let flags = *b.first()?;
        if flags >> 6 != 2 || b.len() < 32 || (200..=207).contains(&b[1]) {
            return None;
        }
        let mut start = 12 + 4 * (flags & 15) as usize;
        let mut ext = 0;
        if flags & 16 != 0 {
            ext = 4 * u16::from_be_bytes([*b.get(start + 2)?, *b.get(start + 3)?]) as usize;
            start += 4;
        }
        let mut end = self.open(b, start)?;
        start += ext;
        if flags & 32 != 0 {
            end = end.checked_sub(b[end - 1] as usize)?;
        }
        let u32_at = |i: usize| u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]]);
        let head = Rtp { kind: b[1] & 127, marker: b[1] & 128 != 0, seq: u16::from_be_bytes([b[2], b[3]]), ts: u32_at(4), ssrc: u32_at(8) };
        Some((head, b.get(start..end)?))
    }

    /// RTCP feedback about `media`: kind 206/1 asks for a keyframe, 205/1 for lost packets.
    fn feedback(&mut self, kind: u8, media: u32, body: &[u8]) -> Vec<u8> {
        let mut b = vec![0x81, kind];
        b.extend((2 + body.len() as u16 / 4).to_be_bytes());
        b.extend(self.ssrc.to_be_bytes());
        b.extend(media.to_be_bytes());
        b.extend(body);
        self.seal(b, 8)
    }
}

#[derive(Default)]
struct Receiver {
    ssrc: Option<u32>,
    rtx: Option<u32>,
    parts: Assembler,
    want_key: bool,
    /// Nothing is usable until a keyframe arrives.
    broken: bool,
    started: bool,
    asked_key: Option<Instant>,
    asked_parts: Option<Instant>,
}

impl Receiver {
    fn announce(&mut self, d: &Value) {
        let best = d["streams"].as_array().into_iter().flatten()
            .filter(|s| s["active"].as_bool() != Some(false) && s["ssrc"].as_u64().is_some_and(|s| s != 0))
            .max_by_key(|s| s["quality"].as_u64().unwrap_or(0));
        let num = |v: &Value| v.as_u64().filter(|&n| n != 0).map(|n| n as u32);
        let ssrc = best.map_or_else(|| num(&d["video_ssrc"]), |s| num(&s["ssrc"]));
        if ssrc.is_some() && ssrc != self.ssrc {
            *self = Self { ssrc, rtx: best.and_then(|s| num(&s["rtx_ssrc"])), ..Self::default() };
        }
    }

    fn packet(&mut self, link: &Link, dave: &mut Dave, s: &Stream, b: &mut [u8]) {
        let Some((h, payload)) = link.rtp(b) else { return };
        match h.kind {
            OPUS if payload.len() > 3 && dave.ready() => {
                if let Some(opus) = dave.open(s.owner, false, payload.to_vec()) {
                    s.room.stream_audio(s.owner, h.seq, h.ts, &opus);
                }
                return;
            }
            H264 if h.ssrc == *self.ssrc.get_or_insert(h.ssrc) => self.parts.push(h.seq, h.ts, h.marker, payload.to_vec()),
            // A resent packet: its original number, then the original payload.
            RTX if self.ssrc.is_some_and(|v| h.ssrc == self.rtx.unwrap_or(v.wrapping_add(1))) => {
                let Some((seq, payload)) = payload.split_first_chunk::<2>() else { return };
                self.parts.push(u16::from_be_bytes(*seq), h.ts, h.marker, payload.to_vec());
            }
            _ => return,
        }
        while let Some(got) = self.parts.pop(Instant::now()) {
            let frame = match got {
                Got::Lost => None,
                Got::Frame(_, p) if p.iter().all(Vec::is_empty) => continue,
                Got::Frame(ts, p) => depacketize(&p).filter(|_| dave.ready()).and_then(|f| dave.open(s.owner, true, f)).map(|f| (ts, f)),
            };
            let Some((ts, frame)) = frame else {
                self.broken = true;
                continue;
            };
            if is_key(&frame) {
                (self.broken, self.want_key, self.started) = (false, false, true);
            }
            if self.started && !self.broken {
                s.room.stream_video(s.owner, ts, frame);
            }
        }
    }

    fn feedback(&mut self, link: &mut Link) -> Vec<Vec<u8>> {
        let (mut out, now) = (Vec::new(), Instant::now());
        let due = |last: &mut Option<Instant>, ms| {
            let due = last.is_none_or(|t| now - t > Duration::from_millis(ms));
            if due {
                *last = Some(now);
            }
            due
        };
        let Some(ssrc) = self.ssrc else { return out };
        if (self.want_key || self.broken || !self.started) && due(&mut self.asked_key, 1000) {
            out.push(link.feedback(206, ssrc, &[]));
        }
        let missing = self.parts.missing();
        if !missing.is_empty() && due(&mut self.asked_parts, 40) {
            let body: Vec<u8> = missing.iter().flat_map(|s| [(s >> 8) as u8, *s as u8, 0, 0]).collect();
            out.push(link.feedback(205, ssrc, &body));
        }
        out
    }
}

#[cfg(test)]
#[path = "stream_test.rs"]
mod tests;
