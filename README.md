# voice-clipper

A small Discord bot in Rust. Say "clip that" (or "clip it", "clip this") in a call, or use `/clip`, and the last 30 seconds get posted to a channel.

There's no archive. Audio and screens are buffered in memory, and temporary files exist only while a video clip is being built.

**Status:** builds and passes its tests, including against a fake Discord with encryption and packet loss. It has not been run on real Discord yet.

## Commands

- `/join`, `/leave`: start or stop listening to your voice channel
- `/clip [seconds]`: post the last bit of the call
- `/clipchannel`: choose where clips go
- `/optout`: leave your voice and screen out of clips, or put them back

`/join` announces publicly that the call is being buffered. Get everyone's OK before using it; recording laws vary.

## Run

Needs Rust, `ffmpeg`, `pkg-config` and the libopus development files (`libopus-dev` on Debian).

```sh
git clone https://github.com/umyeshihello/voice-clipper ~/voice-clipper
cd ~/voice-clipper
mkdir -p models
curl -L https://github.com/k2-fsa/sherpa-onnx/releases/download/kws-models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01.tar.bz2 | tar xj -C models
ln -s sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01 models/kws
install -m 600 .env.example .env   # then put your bot token in it
cargo build --release
mkdir -p ~/.config/systemd/user
ln -s "$PWD/voice-clipper.service" ~/.config/systemd/user/
systemctl --user enable --now voice-clipper
```

Without the keyword model, only `/clip` works.

## Screens

Screens are optional, and off unless `SCREEN_TOKEN` is set. Bots have no documented way to watch Go Live, so it takes a second account, which joins the call muted only while someone is streaming.

> **Warning:** if that's a user account, automating it breaks Discord's terms and can get it banned.

`src/stream.rs` is the receiver and `src/dave.rs` is its end-to-end encryption handshake.

## Credits

- `vendor/songbird` is [songbird](https://github.com/serenity-rs/songbird) 0.6.1 (ISC) with the changes listed in its `PATCH.md`.
- Keyword spotting uses [sherpa-onnx](https://github.com/k2-fsa/sherpa-onnx).
- Protocol details came from [discord-userdoccers](https://github.com/discord-userdoccers/discord-userdoccers) and the [DAVE whitepaper](https://daveprotocol.com).
