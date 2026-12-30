//! End-to-end encryption handshake for one stream connection.
//! Follows https://daveprotocol.com; the MLS work itself is done by `davey`.
use davey::{DAVE_PROTOCOL_VERSION, DaveSession, MediaType, ProposalsOperationType};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;
use tracing::{debug, warn};

pub enum Reply {
    Json(Value),
    Binary(Vec<u8>),
}

pub struct Dave {
    me: u64,
    /// MLS group ID. Ours is a first guess; the server's proposals carry the real one.
    group: u64,
    version: u16,
    session: Option<DaveSession>,
    sender: Option<Vec<u8>>,
    pending: HashMap<u16, u16>,
    pub people: HashSet<u64>,
}

type Failure = Box<dyn std::error::Error + Send + Sync>;

impl Dave {
    pub const MAX_VERSION: u16 = DAVE_PROTOCOL_VERSION;

    pub fn new(me: u64, group: u64) -> Self {
        Self { me, group, version: 0, session: None, sender: None, pending: HashMap::new(), people: HashSet::from([me]) }
    }

    pub fn ready(&self) -> bool {
        self.version == 0 || self.session.as_ref().is_some_and(DaveSession::is_ready)
    }

    /// Start over at `version` and offer the server a fresh key package.
    pub fn begin(&mut self, version: u16) -> Result<Vec<Reply>, Failure> {
        self.version = version;
        let Some(v) = NonZeroU16::new(version) else {
            self.session = None;
            return Ok(vec![]);
        };
        let mut s = DaveSession::new(v, self.me, self.group, None)?;
        if let Some(sender) = &self.sender {
            s.set_external_sender(sender)?;
        }
        let mut out = vec![26];
        out.extend(s.create_key_package()?);
        self.session = Some(s);
        Ok(vec![Reply::Binary(out)])
    }

    pub fn json(&mut self, op: u64, d: &Value) -> Result<Vec<Reply>, Failure> {
        let num = |k: &str| d[k].as_u64().unwrap_or(0) as u16;
        match op {
            21 => {
                self.pending.insert(num("transition_id"), num("protocol_version"));
                if num("transition_id") == 0 {
                    self.execute(0);
                    return Ok(vec![]);
                }
                return Ok(if num("protocol_version") == 0 { vec![transition(23, num("transition_id"))] } else { vec![] });
            }
            22 => self.execute(num("transition_id")),
            24 if num("epoch") == 1 => return self.begin(num("protocol_version")),
            _ => {}
        }
        Ok(vec![])
    }

    fn execute(&mut self, id: u16) {
        if let Some(v) = self.pending.remove(&id) {
            self.version = v;
        }
    }

    pub fn binary(&mut self, op: u8, body: &[u8]) -> Result<Vec<Reply>, Failure> {
        if op == 25 {
            // Can arrive before we know the version.
            self.sender = Some(body.to_vec());
            if let Some(s) = &mut self.session {
                s.set_external_sender(body)?;
            }
            return Ok(vec![]);
        }
        if op == 27
            && let Some(real) = group_id(body)
            && real != self.group
        {
            debug!("stream uses MLS group {real}, we guessed {}", self.group);
            self.group = real;
            return self.begin(self.version);
        }
        let Some(s) = &mut self.session else { return Ok(vec![]) };
        match op {
            27 => {
                let (&kind, proposals) = body.split_first().ok_or("empty proposals")?;
                let kind = if kind == 0 { ProposalsOperationType::APPEND } else { ProposalsOperationType::REVOKE };
                let people: Vec<u64> = self.people.iter().copied().collect();
                let Some(c) = s.process_proposals(kind, proposals, Some(&people))? else { return Ok(vec![]) };
                let mut out = vec![28];
                out.extend(c.commit);
                out.extend(c.welcome.unwrap_or_default());
                Ok(vec![Reply::Binary(out)])
            }
            29 | 30 => {
                let (id, message) = body.split_first_chunk::<2>().ok_or("short MLS message")?;
                let id = u16::from_be_bytes(*id);
                let done = if op == 29 { s.process_commit(message).map_err(Failure::from) } else { s.process_welcome(message).map_err(Failure::from) };
                if let Err(e) = done {
                    warn!("stream encryption handshake failed, retrying: {e}");
                    let mut out = vec![transition(31, id)];
                    out.extend(self.begin(self.version)?);
                    return Ok(out);
                }
                if id == 0 {
                    return Ok(vec![]);
                }
                self.pending.insert(id, self.version);
                Ok(vec![transition(23, id)])
            }
            _ => Ok(vec![]),
        }
    }

    pub fn open(&mut self, from: u64, video: bool, frame: Vec<u8>) -> Option<Vec<u8>> {
        if !frame.ends_with(&[0xfa, 0xfa]) {
            return Some(frame);
        }
        let kind = if video { MediaType::VIDEO } else { MediaType::AUDIO };
        self.session.as_mut()?.decrypt(from, kind, &frame).ok()
    }
}

fn transition(op: u8, id: u16) -> Reply {
    Reply::Json(json!({"op": op, "d": {"transition_id": id}}))
}

/// Group ID in the first message of an op 27 body: kind, vector length, then
/// MLS 1.0 / PublicMessage / 8-byte group ID.
fn group_id(body: &[u8]) -> Option<u64> {
    let b = body.strip_prefix(&[0])?;
    let b = b.get(1 << (b.first()? >> 6)..)?;
    let id = b.strip_prefix(&[0, 1, 0, 1, 8])?.first_chunk::<8>()?;
    Some(u64::from_be_bytes(*id))
}
