//! A stand-in for Discord: gateway, stream server and a person sharing their screen.
use super::*;
use crate::{mix, video};
use openmls::prelude::tls_codec::{DeserializeBytes, Serialize};
use openmls::prelude::*;
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use std::process::Command;
use tokio::net::{TcpListener, TcpStream};

const ME: u64 = 11;
const OWNER: u64 = 22;
const GROUP: u64 = 555; // deliberately not what the client guesses

type Conn = WebSocketStream<TcpStream>;

async fn accept(l: &TcpListener) -> Conn {
    tokio_tungstenite::accept_async(l.accept().await.unwrap().0).await.unwrap()
}

async fn read(ws: &mut Conn) -> Message {
    loop {
        let m = timeout(Duration::from_secs(10), ws.next()).await.expect("client went quiet").unwrap().unwrap();
        // Heartbeats and status aren't interesting here.
        if let Message::Text(t) = &m {
            let op = serde_json::from_str::<Value>(t).unwrap()["op"].as_u64().unwrap();
            if [3, 5, 12, 15].contains(&op) {
                continue;
            }
        }
        return m;
    }
}

async fn expect(ws: &mut Conn, op: u64) -> Value {
    let Message::Text(t) = read(ws).await else { panic!("wanted op {op}, got binary") };
    let v: Value = serde_json::from_str(&t).unwrap();
    assert_eq!(v["op"], op, "{v}");
    v["d"].clone()
}

async fn expect_binary(ws: &mut Conn, op: u8) -> Vec<u8> {
    let Message::Binary(b) = read(ws).await else { panic!("wanted binary op {op}") };
    assert_eq!(b[0], op);
    b[1..].to_vec()
}

async fn tell(ws: &mut Conn, v: Value) {
    ws.send(Message::text(v.to_string())).await.unwrap();
}

async fn tell_binary(ws: &mut Conn, op: u8, body: &[u8]) {
    ws.send(Message::binary([&[0, 7, op], body].concat())).await.unwrap();
}

/// Real H.264, one Annex B chunk per picture.
fn pictures() -> Vec<Vec<u8>> {
    let out = Command::new("ffmpeg")
        .args("-v error -f lavfi -i testsrc2=s=640x360:r=30:d=6 -c:v libx264 -preset veryfast -bf 0 -b:v 1500k -g 60 -x264-params aud=1:scenecut=0 -f h264 -".split(' '))
        .output()
        .unwrap();
    let mut pics: Vec<Vec<u8>> = vec![];
    let b = &out.stdout;
    let starts: Vec<usize> = (0..b.len() - 3).filter(|&i| b[i..i + 3] == [0, 0, 1]).map(|i| i + 3).collect();
    for (i, &s) in starts.iter().enumerate() {
        let end = starts.get(i + 1).map_or(b.len(), |e| e - 3);
        let nal = b[s..end].strip_suffix(&[0]).unwrap_or(&b[s..end]);
        if nal[0] & 31 == 9 {
            pics.push(vec![]);
        } else {
            let p = pics.last_mut().unwrap();
            p.extend([0, 0, 0, 1]);
            p.extend(nal);
        }
    }
    pics
}

/// Split an encrypted picture the way WebRTC does: STAP-A for the small units, FU-A for big ones.
fn packetize(frame: &[u8]) -> Vec<Vec<u8>> {
    let starts: Vec<usize> = (0..frame.len() - 4).filter(|&i| frame[i..i + 4] == [0, 0, 0, 1]).collect();
    let (mut out, mut small) = (vec![], vec![24u8]);
    for (i, &s) in starts.iter().enumerate() {
        let nal = &frame[s + 4..starts.get(i + 1).copied().unwrap_or(frame.len())];
        if nal.len() < 200 {
            small.extend((nal.len() as u16).to_be_bytes());
            small.extend(nal);
            continue;
        }
        if small.len() > 1 {
            out.push(std::mem::replace(&mut small, vec![24]));
        }
        let n = nal[1..].chunks(1100).count();
        for (i, c) in nal[1..].chunks(1100).enumerate() {
            let flags = if i == 0 { 0x80 } else { 0 } | if i + 1 == n { 0x40 } else { 0 };
            out.push([&[nal[0] & 0xe0 | 28, flags | nal[0] & 31], c].concat());
        }
    }
    if small.len() > 1 {
        out.push(small);
    }
    out
}

fn rtp(link: &mut Link, kind: u8, marker: bool, seq: u16, ts: u32, ssrc: u32, payload: &[u8]) -> Vec<u8> {
    let mut b = vec![0x90, kind | (marker as u8) << 7];
    b.extend(seq.to_be_bytes());
    b.extend(ts.to_be_bytes());
    b.extend(ssrc.to_be_bytes());
    b.extend([0xbe, 0xde, 0, 1]);
    b.extend([0x10, 1, 0, 0]); // extension bodies are encrypted too
    b.extend(payload);
    link.seal(b, 16)
}

struct Seen {
    resent: usize,
    keyframes_asked: usize,
}

/// The stream's voice server plus the person streaming.
async fn stream_server(l: TcpListener, pics: Vec<Vec<u8>>, mode: &str) -> Seen {
    let ws = &mut accept(&l).await;
    let hi = expect(ws, 0).await;
    assert_eq!((&hi["server_id"], &hi["channel_id"], &hi["session_id"], &hi["token"]), (&json!("1000"), &json!("1001"), &json!("sess"), &json!("stream-token")));
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    tell(ws, json!({"op": 8, "d": {"heartbeat_interval": 1000}})).await;
    tell(ws, json!({"op": 2, "d": {"ssrc": 5, "ip": "127.0.0.1", "port": udp.local_addr().unwrap().port(), "modes": [mode]}})).await;

    let mut b = [0; 1500];
    let (n, peer) = udp.recv_from(&mut b).await.unwrap();
    assert_eq!((n, &b[..8]), (74, &[0, 1, 0, 70, 0, 0, 0, 5][..]));
    let mut r = [0u8; 74];
    r[1] = 2;
    r[8..17].copy_from_slice(b"127.0.0.1");
    r[72..].copy_from_slice(&peer.port().to_be_bytes());
    udp.send_to(&r, peer).await.unwrap();
    let pick = expect(ws, 1).await;
    assert_eq!((&pick["data"]["port"], &pick["data"]["mode"]), (&json!(peer.port()), &json!(mode)));

    // The server vouches for who joins the MLS group.
    let provider = OpenMlsRustCrypto::default();
    let signer = SignatureKeyPair::new(SignatureScheme::ECDSA_SECP256R1_SHA256).unwrap();
    let sender = ExternalSender::new(signer.public().into(), BasicCredential::new(b"server".to_vec()).into()).tls_serialize_detached().unwrap();
    let invite = |key_package: &[u8]| {
        let kp = KeyPackageIn::tls_deserialize_exact_bytes(key_package).unwrap().validate(provider.crypto(), ProtocolVersion::Mls10).unwrap();
        let m = ExternalProposal::new_add::<OpenMlsRustCrypto>(kp, GroupId::from_slice(&GROUP.to_be_bytes()), 0.into(), &signer, SenderExtensionIndex::new(0)).unwrap();
        VLBytes::new(m.tls_serialize_detached().unwrap()).tls_serialize_detached().unwrap()
    };
    let mut owner = davey::DaveSession::new(1.try_into().unwrap(), OWNER, GROUP, None).unwrap();
    owner.set_external_sender(&sender).unwrap();
    let owner_kp = owner.create_key_package().unwrap();

    tell_binary(ws, 25, &sender).await; // before the client even knows it needs it
    let key: Vec<u8> = (0..32).collect();
    tell(ws, json!({"op": 4, "d": {"mode": mode, "secret_key": key, "video_codec": "H264", "dave_protocol_version": 1}})).await;
    expect_binary(ws, 26).await; // for the wrong group
    tell_binary(ws, 27, &[&[0][..], &invite(&owner_kp)].concat()).await;
    let theirs = expect_binary(ws, 26).await;
    let c = owner.process_proposals(davey::ProposalsOperationType::APPEND, &invite(&theirs), None).unwrap().unwrap();
    owner.process_commit(&c.commit).unwrap();
    tell_binary(ws, 30, &[&[0, 3][..], &c.welcome.unwrap()].concat()).await;
    assert_eq!(expect(ws, 23).await["transition_id"], 3);
    tell(ws, json!({"op": 22, "d": {"transition_id": 3}})).await;
    tell(ws, json!({"op": 12, "d": {"user_id": OWNER.to_string(), "audio_ssrc": 70, "video_ssrc": 71, "streams": [{"ssrc": 71, "rtx_ssrc": 72, "quality": 100, "active": true}]}})).await;

    let mut link = Link::new(mode, &key, 0).unwrap();
    let tone = mix::tests::encode(&mix::tests::tone(440.0, 6.0));
    let (mut seq, mut rtx, mut history) = (65_400u16, 0u16, HashMap::new());
    let (mut seen, mut sent, mut lost_for_good) = (Seen { resent: 0, keyframes_asked: 0 }, 0, None);
    let began = tokio::time::Instant::now();
    let mut audio = tone.iter().enumerate();
    for (i, pic) in pics.iter().enumerate() {
        let ts = i as u32 * 3000;
        let frame = owner.encrypt(davey::MediaType::VIDEO, davey::Codec::H264, pic).unwrap().into_owned();
        let parts = packetize(&frame);
        let last = parts.len() - 1;
        let mut wire = vec![];
        for (j, p) in parts.into_iter().enumerate() {
            history.insert(seq, (ts, j == last, p.clone()));
            sent += 1;
            if i == 70 && j == 0 {
                lost_for_good = Some(seq);
            } else if sent % 23 != 0 {
                wire.push(rtp(&mut link, H264, j == last, seq, ts, 71, &p));
            }
            seq = seq.wrapping_add(1);
        }
        if i % 5 == 1 {
            wire.reverse();
        }
        while let Some((k, opus)) = audio.next_if_at(i) {
            let opus = owner.encrypt(davey::MediaType::AUDIO, davey::Codec::OPUS, opus).unwrap().into_owned();
            wire.push(rtp(&mut link, OPUS, false, k as u16, k as u32 * 960, 70, &opus));
        }
        for w in wire {
            udp.send_to(&w, peer).await.unwrap();
        }
        // Serve feedback until the next picture is due.
        while let Ok(Ok((n, _))) = tokio::time::timeout_at(began + Duration::from_micros(33_333 * (i as u64 + 1)), udp.recv_from(&mut b)).await {
            let end = link.open(&mut b[..n], 8).expect("feedback decrypts");
            assert_eq!(b[8..12], 71u32.to_be_bytes());
            assert_eq!(u16::from_be_bytes([b[2], b[3]]) as usize * 4 + 4, end);
            if b[1] == 206 {
                seen.keyframes_asked += 1;
                continue;
            }
            for lost in b[12..end].chunks(4).map(|c| u16::from_be_bytes([c[0], c[1]])).collect::<Vec<_>>() {
                if Some(lost) != lost_for_good {
                    let (ts, marker, p) = &history[&lost];
                    let again = rtp(&mut link, RTX, *marker, rtx, *ts, 72, &[&lost.to_be_bytes()[..], p].concat());
                    udp.send_to(&again, peer).await.unwrap();
                    (rtx, seen.resent) = (rtx + 1, seen.resent + 1);
                }
            }
        }
    }
    seen
}

trait Due<'a> {
    fn next_if_at(&mut self, picture: usize) -> Option<(usize, &'a Vec<u8>)>;
}
impl<'a> Due<'a> for std::iter::Enumerate<std::slice::Iter<'a, Vec<u8>>> {
    fn next_if_at(&mut self, picture: usize) -> Option<(usize, &'a Vec<u8>)> {
        let due = self.clone().next().is_some_and(|(k, _)| k * 20 <= picture * 33);
        due.then(|| self.next()).flatten()
    }
}

fn probe(file: &std::path::Path) -> (String, String) {
    let run = |bin: &str, args: &str| Command::new(bin).args(args.split(' ')).arg(file).output().unwrap();
    let info = run("ffprobe", "-v error -count_frames -show_entries stream=codec_name,width,height,nb_read_frames,duration -of csv=p=0");
    let play = Command::new("ffmpeg").args(["-v", "error", "-i"]).arg(file).args(["-f", "null", "-"]).output().unwrap();
    (String::from_utf8(info.stdout).unwrap(), String::from_utf8(play.stderr).unwrap())
}

async fn whole_path(mode: &'static str) {
    let _ = tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).with_test_writer().try_init();
    let (gate, media) = (TcpListener::bind("127.0.0.1:0").await.unwrap(), TcpListener::bind("127.0.0.1:0").await.unwrap());
    let host = format!("ws://{}", media.local_addr().unwrap());
    let screens = Screens::start_at("tok".into(), format!("ws://{}", gate.local_addr().unwrap()));
    let room = Arc::new(Room::new(9, 60, 60));
    let video_server = tokio::spawn(stream_server(media, pictures(), mode));

    let ws = &mut accept(&gate).await;
    tell(ws, json!({"op": 10, "d": {"heartbeat_interval": 60_000}})).await;
    assert_eq!(expect(ws, 2).await["token"], "tok");
    assert_eq!(expect(ws, 1).await, Value::Null);
    tell(ws, json!({"op": 0, "s": 1, "t": "READY", "d": {"session_id": "sess", "user": {"id": ME.to_string(), "username": "watcher"}}})).await;
    screens.want.send_replace(Some(Want { room: room.clone(), channel: 33, users: BTreeSet::from([OWNER]) }));
    let join = expect(ws, 4).await;
    assert_eq!((&join["guild_id"], &join["channel_id"], &join["self_mute"]), (&json!("9"), &json!("33"), &json!(true)));
    tell(ws, json!({"op": 0, "s": 2, "t": "VOICE_STATE_UPDATE", "d": {"user_id": ME.to_string(), "session_id": "sess", "channel_id": "33"}})).await;
    let stream_key = expect(ws, 20).await["stream_key"].clone();
    assert_eq!(stream_key, "guild:9:33:22");
    assert_eq!(screens.account(), ME);
    tell(ws, json!({"op": 0, "s": 3, "t": "STREAM_CREATE", "d": {"stream_key": stream_key, "rtc_server_id": "1000", "rtc_channel_id": "1001"}})).await;
    tell(ws, json!({"op": 0, "s": 4, "t": "STREAM_SERVER_UPDATE", "d": {"stream_key": stream_key, "token": "stream-token", "endpoint": host}})).await;

    let seen = video_server.await.unwrap();
    let end = room.now() + 1;
    println!("{mode}: {} packets resent, keyframe asked for {} times", seen.resent, seen.keyframes_asked);
    assert!(seen.resent > 10 && seen.keyframes_asked > 0);

    let clip = room.videos.lock().unwrap()[&OWNER].clip(end - 5_000).unwrap();
    let snapshot = room.ring.lock().unwrap().snapshot(0);
    let voice = mix::render(&snapshot, clip.start, end, false).unwrap().expect("stream sound was buffered");
    let file = std::env::temp_dir().join(format!("golive-{mode}.mp4"));
    let mp4 = video::mp4(&clip, Some(&voice), end - clip.start).await.unwrap();
    std::fs::write(&file, &mp4).unwrap();
    let (info, errors) = probe(&file);
    println!("{} KB\n{info}", mp4.len() / 1000);
    assert_eq!(errors, "", "the clip must decode cleanly");
    assert!(info.contains("h264,640,360") && info.contains("aac"));
    let frames: usize = info.lines().next().unwrap().rsplit(',').next().unwrap().parse().unwrap();
    // 180 pictures, minus 70..120: from the packet lost for good to the next keyframe.
    assert!((125..=131).contains(&frames), "{frames} frames");

    // Nobody live any more: the account leaves the call.
    screens.want.send_replace(None);
    let leave = expect(ws, 4).await;
    assert_eq!((&leave["guild_id"], &leave["channel_id"]), (&json!("9"), &Value::Null));
}

#[tokio::test]
async fn aes() {
    whole_path("aead_aes256_gcm_rtpsize").await;
}

#[tokio::test]
async fn chacha() {
    whole_path("aead_xchacha20_poly1305_rtpsize").await;
}
