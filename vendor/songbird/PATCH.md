songbird 0.6.1 with two changes, both in src/driver/tasks/udp_rx/mod.rs:

1. Encrypted audio from an SSRC with no known owner is matched to a member by trying each
   member's key, instead of being dropped until Discord happens to announce the owner.
2. Without DecodeMode::Decode there is no jitter buffer, per-user decoder or 50 Hz timer.
