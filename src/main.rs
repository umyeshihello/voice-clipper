mod dave;
mod kws;
mod mix;
mod ring;
mod stream;
mod video;

use ring::{Packet, Ring};
use serde::{Deserialize, Serialize};
use serenity::all::*;
use songbird::driver::DecodeMode;
use songbird::{CoreEvent, Event as VoiceEvent, EventContext, SerenityInit, Songbird};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

const MAX_FILE: usize = 20 << 20;

fn env_or<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[derive(Default, Serialize, Deserialize)]
struct Settings {
    /// Guild to clip channel.
    channels: HashMap<u64, u64>,
    optout: HashSet<u64>,
}

struct Shared {
    settings: Mutex<Settings>,
    path: PathBuf,
    rooms: Mutex<HashMap<u64, Arc<Room>>>,
    keywords: Option<SyncSender<kws::Heard>>,
    screens: Option<stream::Screens>,
    video_secs: u32,
    clip_secs: u32,
    buffer_secs: u32,
}

impl Shared {
    fn change(&self, f: impl FnOnce(&mut Settings)) {
        let mut s = self.settings.lock().unwrap();
        f(&mut s);
        let tmp = self.path.with_extension("tmp");
        let saved = serde_json::to_vec(&*s).map_err(Into::into).and_then(|b| std::fs::write(&tmp, b)).and_then(|()| std::fs::rename(&tmp, &self.path));
        if let Err(e) = saved {
            error!("saving settings: {e}");
        }
    }

    fn room(&self, guild: GuildId) -> Option<Arc<Room>> {
        self.rooms.lock().unwrap().get(&guild.get()).cloned()
    }
}

/// One call being listened to.
struct Room {
    id: u64,
    joined: Instant,
    ring: Mutex<Ring>,
    speakers: Mutex<HashMap<u32, u64>>,
    last_spoken: Mutex<Option<Instant>>,
    videos: Mutex<HashMap<u64, video::Video>>,
    video_ms: u32,
}

impl Room {
    fn new(id: u64, buffer_secs: u32, video_secs: u32) -> Self {
        Self {
            id,
            joined: Instant::now(),
            ring: Mutex::new(Ring::new((buffer_secs + 15) * 1000)),
            speakers: Mutex::default(),
            last_spoken: Mutex::default(),
            videos: Mutex::default(),
            video_ms: (video_secs + 15) * 1000,
        }
    }

    /// Ms since joining; every buffer runs on this clock.
    fn now(&self) -> u32 {
        self.joined.elapsed().as_millis() as u32
    }

    fn stream_video(&self, user: u64, ts: u32, frame: Vec<u8>) {
        let at = self.now();
        self.videos.lock().unwrap().entry(user).or_insert_with(|| video::Video::new(self.video_ms)).push(at, ts, frame);
    }

    /// A stream's sound sits in the same buffer as the voices. Streams number their sources
    /// separately, so give each its own number here.
    fn stream_audio(&self, user: u64, seq: u16, ts: u32, opus: &[u8]) {
        if opus.len() <= 1500 {
            let at = self.now();
            self.ring.lock().unwrap().push(Packet { seq, ssrc: user as u32 | 1 << 31, ts, at, data: opus });
        }
    }
}

#[derive(Clone)]
struct Listener(Arc<Room>, Arc<Shared>);

#[serenity::async_trait]
impl songbird::EventHandler for Listener {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<VoiceEvent> {
        let Self(room, shared) = self;
        match ctx {
            EventContext::SpeakingStateUpdate(s) => {
                if let Some(u) = s.user_id {
                    room.speakers.lock().unwrap().insert(s.ssrc, u.0);
                }
            }
            EventContext::RtpPacket(p) => {
                let rtp = p.rtp();
                let body = &p.packet[p.packet.len() - songbird::packet::Packet::payload(&rtp).len()..];
                let opus = body.get(p.payload_offset..body.len().checked_sub(p.payload_end_pad)?)?;
                // Three bytes or fewer is Discord's "stopped talking" filler.
                if opus.len() <= 3 || opus.len() > 1500 {
                    return None;
                }
                let ssrc = rtp.get_ssrc();
                let user = room.speakers.lock().unwrap().get(&ssrc).copied();
                if user.is_some_and(|u| shared.settings.lock().unwrap().optout.contains(&u)) {
                    return None;
                }
                room.ring.lock().unwrap().push(Packet {
                    seq: rtp.get_sequence().into(),
                    ssrc,
                    ts: rtp.get_timestamp().into(),
                    at: room.now(),
                    data: opus,
                });
                if let Some(k) = &shared.keywords {
                    // If the listener ever falls behind, skip words rather than delay audio.
                    let _ = k.try_send(kws::Heard { room: room.id, ssrc, opus: opus.into() });
                }
            }
            _ => {}
        }
        None
    }
}

struct Handler(Arc<Shared>);

fn voice_channel(ctx: &Context, guild: GuildId, user: UserId) -> Option<ChannelId> {
    ctx.cache.guild(guild)?.voice_states.get(&user)?.channel_id
}

async fn songbird(ctx: &Context) -> Arc<Songbird> {
    songbird::get(ctx).await.expect("registered at startup")
}

/// Render and post. The error is something to show a person.
async fn clip(http: &Http, shared: &Shared, room: &Room, secs: u32, by: Option<u64>) -> Result<ChannelId, String> {
    let guild = room.id;
    let channel = shared.settings.lock().unwrap().channels.get(&guild).copied().ok_or("Pick a channel first with /clipchannel.")?;
    let channel = ChannelId::new(channel);
    let end = room.now() + 1;
    // Videos start on a keyframe, so they can begin a little earlier than asked.
    let snapshot = room.ring.lock().unwrap().snapshot(end.saturating_sub(secs * 1000 + 15_000));
    let snapshot: Arc<[u8]> = snapshot.into();
    let render = |start: u32, trim: bool| {
        let s = snapshot.clone();
        async move {
            match tokio::task::spawn_blocking(move || mix::render(&s, start, end, trim)).await {
                Ok(Ok(v)) => Ok(v),
                Ok(Err(e)) => Err(format!("Couldn't mix the audio: {e}")),
                Err(e) => Err(format!("Couldn't mix the audio: {e}")),
            }
        }
    };

    let who = by.map_or("Someone".into(), |u| format!("<@{u}>"));
    let msg = CreateMessage::new().content(format!("{who} clipped the last {secs}s")).allowed_mentions(CreateAllowedMentions::new());
    let video_secs = secs.min(shared.video_secs);
    let clips: Vec<_> = {
        let videos = room.videos.lock().unwrap();
        videos.iter().filter_map(|(&u, v)| Some((u, v.clip(end.saturating_sub(video_secs * 1000))?))).collect()
    };
    let mut posted = false;
    for (user, v) in clips {
        let voice = render(v.start, false).await?;
        let sent = match video::mp4(&v, voice.as_deref(), end - v.start).await {
            Ok(f) if f.len() <= MAX_FILE => channel.send_files(http, [CreateAttachment::bytes(f, "clip.mp4")], msg.clone()).await.map(drop).map_err(|e| e.to_string()),
            Ok(f) => Err(format!("{} bytes is too big", f.len())),
            Err(e) => Err(e.to_string()),
        };
        match sent {
            Ok(()) => posted = true,
            Err(e) => warn!("screen clip from {user}: {e}"),
        }
    }
    // Screens are kept for less time than voices, so a long clip still needs its audio.
    if posted && secs <= shared.video_secs {
        return Ok(channel);
    }
    let audio = render(end.saturating_sub(secs * 1000), true).await?.ok_or("Nobody has said anything in that stretch.")?;
    let file = CreateAttachment::bytes(audio, "clip.ogg");
    channel.send_files(http, [file], msg).await.map_err(|e| format!("Couldn't post in <#{channel}>: {e}"))?;
    Ok(channel)
}

impl Handler {
    async fn join(&self, ctx: &Context, guild: GuildId, user: UserId, text: ChannelId) -> Result<String, String> {
        let channel = voice_channel(ctx, guild, user).ok_or("Join a voice channel first.")?;
        let sb = songbird(ctx).await;
        let call = sb.get_or_insert(guild);
        let current = call.lock().await.current_channel().map(|c| c.0.get());
        if self.0.room(guild).is_some() && current == Some(channel.get()) {
            return Err("I'm already listening there.".into());
        }
        let room = Arc::new(Room::new(guild.get(), self.0.buffer_secs, self.0.video_secs));
        {
            // Listen before connecting, so the first "who is who" events aren't missed.
            let mut c = call.lock().await;
            c.remove_all_global_events();
            let l = Listener(room.clone(), self.0.clone());
            c.add_global_event(CoreEvent::SpeakingStateUpdate.into(), l.clone());
            c.add_global_event(CoreEvent::RtpPacket.into(), l);
            let _ = c.mute(true).await;
        }
        self.0.rooms.lock().unwrap().insert(guild.get(), room);
        if let Err(e) = sb.join(guild, channel).await {
            self.leave(ctx, guild).await;
            return Err(format!("Couldn't join <#{channel}>: {e}"));
        }
        self.sync_screens(ctx, guild);
        if !self.0.settings.lock().unwrap().channels.contains_key(&guild.get()) {
            self.0.change(|s| _ = s.channels.insert(guild.get(), text.get()));
        }
        let to = self.0.settings.lock().unwrap().channels[&guild.get()];
        let say = if self.0.keywords.is_some() { "Say \"clip that\" or use /clip" } else { "Use /clip" };
        Ok(format!(
            "Listening in <#{channel}>. {say} to post the last {}s in <#{to}>.\nThe last {} minutes are kept in memory only, and nothing is saved unless someone clips. /optout leaves you out.",
            self.0.clip_secs,
            self.0.buffer_secs / 60
        ))
    }

    /// Tell the screen account who in this call is live. It only joins while somebody is.
    fn sync_screens(&self, ctx: &Context, guild: GuildId) {
        let Some(screens) = &self.0.screens else { return };
        let me = ctx.cache.current_user().id;
        let want = self.0.room(guild).and_then(|room| {
            let g = ctx.cache.guild(guild)?;
            let channel = g.voice_states.get(&me)?.channel_id?;
            let settings = self.0.settings.lock().unwrap();
            let users: std::collections::BTreeSet<u64> = g
                .voice_states
                .values()
                .filter(|v| v.channel_id == Some(channel) && v.self_stream == Some(true))
                .map(|v| v.user_id.get())
                .filter(|u| !settings.optout.contains(u))
                .collect();
            (!users.is_empty()).then_some(stream::Want { room, channel: channel.get(), users })
        });
        screens.want.send_if_modified(|now| {
            // One account can only be in one call: first server to go live keeps it.
            let same = match (&*now, &want) {
                (None, None) => true,
                (Some(a), None) => a.room.id != guild.get(),
                (Some(a), Some(b)) => a.room.id != b.room.id || (Arc::ptr_eq(&a.room, &b.room) && a.channel == b.channel && a.users == b.users),
                (None, Some(_)) => false,
            };
            if !same {
                *now = want;
            }
            !same
        });
    }

    async fn leave(&self, ctx: &Context, guild: GuildId) -> bool {
        let had = self.0.rooms.lock().unwrap().remove(&guild.get()).is_some();
        let _ = songbird(ctx).await.remove(guild).await;
        self.sync_screens(ctx, guild);
        had
    }

    async fn command(&self, ctx: &Context, c: &CommandInteraction, guild: GuildId) -> Result<String, String> {
        let user = c.user.id;
        let here = async || {
            let room = self.0.room(guild).ok_or("I'm not in a call. Use /join.")?;
            let mine = songbird(ctx).await.get(guild).ok_or("I'm not in a call. Use /join.")?.lock().await.current_channel();
            match voice_channel(ctx, guild, user) {
                Some(ch) if mine.is_some_and(|m| m.0.get() == ch.get()) => Ok(room),
                _ => Err("You need to be in the call for that."),
            }
        };
        let arg = c.data.options.first().map(|o| &o.value);
        match c.data.name.as_str() {
            "join" => self.join(ctx, guild, user, c.channel_id).await,
            "leave" => Ok(if self.leave(ctx, guild).await { "Left, and the buffer is gone." } else { "I'm not in a call." }.into()),
            "clip" => {
                let room = here().await?;
                let secs = arg.and_then(|v| v.as_i64()).map_or(self.0.clip_secs, |s| s as u32).clamp(5, self.0.buffer_secs);
                clip(&ctx.http, &self.0, &room, secs, Some(user.get())).await.map(|ch| format!("Posted in <#{ch}>."))
            }
            "clipchannel" => {
                let ch = arg.and_then(|v| v.as_channel_id()).ok_or("Pick a channel.")?;
                self.0.change(|s| _ = s.channels.insert(guild.get(), ch.get()));
                Ok(format!("Clips will go to <#{ch}>."))
            }
            "optout" => {
                let mut out = false;
                self.0.change(|s| {
                    out = s.optout.insert(user.get());
                    if !out {
                        s.optout.remove(&user.get());
                    }
                });
                if out && let Some(room) = self.0.room(guild) {
                    room.videos.lock().unwrap().remove(&user.get());
                }
                self.sync_screens(ctx, guild);
                Ok(if out { "Your voice and screen won't be buffered or clipped from now on. Run /optout again to undo." } else { "You're included in clips again." }.into())
            }
            _ => Err("Unknown command.".into()),
        }
    }
}

fn commands() -> Vec<CreateCommand> {
    let cmd = |name: &str, about: &str| CreateCommand::new(name).description(about).contexts(vec![InteractionContext::Guild]);
    vec![
        cmd("join", "Listen to your voice channel so moments can be clipped"),
        cmd("leave", "Leave the call and drop the buffer"),
        cmd("clip", "Post the last bit of the call").add_option(
            CreateCommandOption::new(CommandOptionType::Integer, "seconds", "How far back to go").min_int_value(5).max_int_value(env_or("BUFFER_SECONDS", 300)),
        ),
        cmd("clipchannel", "Choose where clips are posted").default_member_permissions(Permissions::MANAGE_CHANNELS).add_option(
            CreateCommandOption::new(CommandOptionType::Channel, "channel", "Where clips go").required(true).channel_types(vec![ChannelType::Text, ChannelType::Voice, ChannelType::PublicThread]),
        ),
        cmd("optout", "Leave your voice and screen out of clips, or put them back"),
    ]
}

#[serenity::async_trait]
impl EventHandler for Handler {
    async fn ready(&self, ctx: Context, me: Ready) {
        match Command::set_global_commands(&ctx.http, commands()).await {
            Ok(c) => info!("ready as {} with {} commands", me.user.name, c.len()),
            Err(e) => error!("registering commands: {e}"),
        }
    }

    async fn interaction_create(&self, ctx: Context, i: Interaction) {
        let Interaction::Command(c) = i else { return };
        let Some(guild) = c.guild_id else { return };
        // Joining is announced to everyone, since it means people are being buffered.
        let ack = if c.data.name == "join" { c.defer(&ctx.http).await } else { c.defer_ephemeral(&ctx.http).await };
        if let Err(e) = ack {
            return warn!("acknowledging /{}: {e}", c.data.name);
        }
        let text = self.command(&ctx, &c, guild).await.unwrap_or_else(|e| e);
        if let Err(e) = c.edit_response(&ctx.http, EditInteractionResponse::new().content(text)).await {
            warn!("answering /{}: {e}", c.data.name);
        }
    }

    async fn voice_state_update(&self, ctx: Context, _: Option<VoiceState>, new: VoiceState) {
        let Some(guild) = new.guild_id else { return };
        if self.0.room(guild).is_none() {
            return;
        }
        let me = ctx.cache.current_user().id;
        let alone = ctx.cache.guild(guild).is_some_and(|g| {
            let Some(mine) = g.voice_states.get(&me).and_then(|v| v.channel_id) else { return false };
            let watcher = self.0.screens.as_ref().map_or(0, |s| s.account());
            !g.voice_states.values().any(|v| v.channel_id == Some(mine) && v.user_id != me && v.user_id.get() != watcher)
        });
        let kicked = new.user_id == me && new.channel_id.is_none();
        if alone || kicked {
            info!("leaving {guild}: {}", if alone { "call is empty" } else { "disconnected" });
            self.leave(&ctx, guild).await;
        } else {
            self.sync_screens(&ctx, guild);
        }
    }

    async fn cache_ready(&self, _: Context, guilds: Vec<GuildId>) {
        info!("in {} servers", guilds.len());
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).with_ansi(false).without_time().init();
    let token = std::env::var("DISCORD_TOKEN").map_err(|_| "DISCORD_TOKEN is not set")?;
    let path = PathBuf::from(env_or("SETTINGS", "settings.json".to_owned()));
    let settings = match std::fs::read(&path) {
        Ok(b) => serde_json::from_slice(&b)?,
        Err(_) => Settings::default(),
    };
    let (hits_tx, mut hits) = tokio::sync::mpsc::unbounded_channel();
    let keywords = kws::start(&PathBuf::from(env_or("KWS_DIR", "models/kws".to_owned())), hits_tx);
    if keywords.is_none() {
        warn!("keyword model not found, only /clip will work");
    }
    let shared = Arc::new(Shared {
        settings: Mutex::new(settings),
        path,
        rooms: Mutex::default(),
        keywords,
        screens: std::env::var("SCREEN_TOKEN").ok().filter(|t| !t.is_empty()).map(stream::Screens::start),
        video_secs: env_or("VIDEO_SECONDS", 60),
        clip_secs: env_or("CLIP_SECONDS", 30),
        buffer_secs: env_or("BUFFER_SECONDS", 300),
    });

    let mut cache = serenity::cache::Settings::default();
    cache.max_messages = 0;
    let mut client = Client::builder(token, GatewayIntents::GUILDS | GatewayIntents::GUILD_VOICE_STATES)
        .cache_settings(cache)
        .event_handler(Handler(shared.clone()))
        .register_songbird_from_config(songbird::Config::default().decode_mode(DecodeMode::Decrypt).preallocated_tracks(0))
        .await?;

    let http = client.http.clone();
    tokio::spawn(async move {
        while let Some((guild, ssrc)) = hits.recv().await {
            let Some(room) = shared.room(GuildId::new(guild)) else { continue };
            // Two people yelling it at once is still one clip.
            let last = room.last_spoken.lock().unwrap().replace(Instant::now());
            if last.is_some_and(|t| t.elapsed() < Duration::from_secs(5)) {
                continue;
            }
            let (http, shared) = (http.clone(), shared.clone());
            tokio::spawn(async move {
                let by = room.speakers.lock().unwrap().get(&ssrc).copied();
                if let Err(e) = clip(&http, &shared, &room, shared.clip_secs, by).await {
                    warn!("spoken clip: {e}");
                }
            });
        }
    });
    client.start().await?;
    Ok(())
}
