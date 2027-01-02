//! Discord v8 UDP voice and bounded video transport. Call on a current-thread Tokio
//! runtime (or LocalSet). Native DAVE handles never cross a thread boundary.
//! No microphone, desktop or pipeline URL is implicit. A dropped voice websocket resumes
//! the established session before the call ends.
use crate::{
    capture::{self, Codec},
    when_some,
};
use davey::DAVE_PROTOCOL_VERSION;
use futures_util::{SinkExt, StreamExt};
use rand_core::{OsRng, RngCore};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, SocketAddr},
    rc::Rc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::{TcpStream, UdpSocket},
    sync::{
        mpsc::{self, error::TrySendError},
        watch,
    },
    time::{self, Instant},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{protocol::WebSocketConfig, Message},
    MaybeTlsStream, WebSocketStream,
};
use zeroize::Zeroizing;
mod annex_b;
mod av1;
mod camera;
mod mls;
mod pacer;
mod rate;
mod rtp;
mod twcc;
pub use mls::Identity;
use mls::Mls;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const USERS: usize = 256;
const DEADLINE: Duration = Duration::from_secs(30);
/// Prefixes errors for closes that end the session, which a reconnect with the same credentials cannot recover.
pub const SESSION_CLOSED: &str = "Discord closed the voice session";
/// Discord's web client announces this camera budget whatever the capture size.
const CAMERA: capture::VideoSettings = capture::VideoSettings {
    codec: Codec::H264,
    width: 1280,
    height: 720,
    fps: 30,
    bitrate: 2_500_000,
};

// Deliberately neither Debug nor Serialize. Never include credentials or remote
// payloads/native MLS error strings in errors, callbacks, or logs.
pub struct Credentials {
    /// Clone the same identity for all connections belonging to this call.
    pub identity: Rc<Identity>,
    pub server_id: String,
    pub channel_id: String,
    pub user_id: String,
    pub session_id: Zeroizing<String>,
    pub token: Zeroizing<String>,
    pub endpoint: String,
}

/// Each mode owns only the bounded queues it uses. Keep capacities at most 64.
pub enum Mode {
    /// `speaking` is the announced Speaking flag. Muted callers clear it and stop input.
    /// A full `video` queue drops the frame and requests a keyframe. `keyframes`
    /// names a user whose camera the caller must restart from a keyframe.
    /// While `camera` is on, H.264 `camera_frames` are sent, and the caller must
    /// encode a keyframe for each `camera_keyframes` notification. Cameras of
    /// `hidden` users are not received.
    Voice {
        input: mpsc::Receiver<capture::Frame>,
        output: mpsc::Sender<ReceivedFrame>,
        video: mpsc::Sender<ReceivedVideo>,
        keyframes: watch::Receiver<u64>,
        speaking: watch::Receiver<bool>,
        camera: watch::Receiver<bool>,
        camera_frames: mpsc::Receiver<capture::Frame>,
        camera_keyframes: mpsc::Sender<()>,
        hidden: watch::Receiver<BTreeSet<u64>>,
    },
    /// The caller must force a capture keyframe for each bounded request notification.
    /// `codecs` lists what capture can encode. `codec` starts as the codec capture
    /// produces and changes to Discord's choice, which capture must then switch to.
    /// Video frames in any other codec are dropped.
    GoLive {
        settings: capture::VideoSettings,
        codecs: Vec<Codec>,
        codec: watch::Sender<Codec>,
        video: mpsc::Receiver<capture::Frame>,
        audio: Option<mpsc::Receiver<capture::Frame>>,
        keyframes: mpsc::Sender<()>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Status {
    /// True when the voice gateway and encrypted UDP transport are established.
    pub transport_ready: bool,
    pub video_bitrate: u32,
    /// Voice gateway heartbeat round trip in milliseconds.
    pub ping: u32,
}

/// A decrypted Opus RTP packet from `user`, ready for native playback.
pub struct ReceivedFrame {
    pub user: u64,
    pub ssrc: u32,
    pub packet: Vec<u8>,
}

/// A remote camera's decrypted H.264 access unit, or the end of that camera.
pub enum ReceivedVideo {
    /// `timestamp` is in 90 kHz ticks, increasing within a stream. The first
    /// frame of a stream is a keyframe that replaces any earlier decoder.
    Frame {
        user: u64,
        first: bool,
        keyframe: bool,
        timestamp: u64,
        data: Vec<u8>,
    },
    Ended(u64),
}

/// Cancel by dropping the future. Errors are sanitized.
/// The caller owns capture and drops it when this returns.
pub async fn run(
    credentials: &Credentials,
    mode: Mode,
    status_tx: watch::Sender<Status>,
) -> Result<(), String> {
    Call::connect(credentials, mode, status_tx)
        .await?
        .run()
        .await
}

async fn send(ws: &mut Socket, message: Message) -> Result<(), String> {
    time::timeout(Duration::from_secs(5), ws.send(message))
        .await
        .map_err(|_| "Voice websocket write timed out")?
        .map_err(|_| "Voice websocket write failed".into())
}
async fn event(ws: &mut Socket, op: u8, data: Value) -> Result<(), String> {
    send(
        ws,
        Message::Text(json!({"op":op,"d":data}).to_string().into()),
    )
    .await
}
async fn binary(ws: &mut Socket, op: u8, bytes: Vec<u8>) -> Result<(), String> {
    if bytes.len() > 1024 * 1024 {
        return Err("DAVE output exceeded limit".into());
    }
    send(ws, Message::Binary([&[op], &bytes[..]].concat().into())).await
}
fn int<T: TryFrom<u64>>(v: &Value, key: &str) -> Result<T, String> {
    let value = v[key].as_u64().ok_or("Malformed voice control message")?;
    T::try_from(value).map_err(|_| "Voice control integer out of range".into())
}
fn codec_name(codec: Codec) -> &'static str {
    match codec {
        Codec::Opus => "opus",
        Codec::H264 => "H264",
        Codec::H265 => "H265",
        Codec::Av1 => "AV1",
    }
}
fn valid_id(text: &str) -> bool {
    text.len() <= 20 && text.bytes().all(|b| b.is_ascii_digit()) && text.parse::<u64>().is_ok()
}
fn id(v: &Value) -> Result<String, String> {
    v.as_str()
        .filter(|text| valid_id(text))
        .map(str::to_owned)
        .ok_or_else(|| "Malformed voice user ID".into())
}
fn version(v: &Value, key: &str) -> Result<u16, String> {
    int(v, key)
        .ok()
        .filter(|value| (1..=DAVE_PROTOCOL_VERSION).contains(value))
        .ok_or_else(|| "Unsupported DAVE version, plaintext forbidden".into())
}
async fn open(value: &str) -> Result<Socket, String> {
    let config = WebSocketConfig::default()
        .max_message_size(Some(1024 * 1024))
        .max_frame_size(Some(1024 * 1024));
    let connection = connect_async_with_config(endpoint(value)?, Some(config), false);
    let (ws, _) = time::timeout(Duration::from_secs(15), connection)
        .await
        .map_err(|_| "Voice websocket connection timed out")?
        .map_err(|_| "Voice websocket connection failed")?;
    Ok(ws)
}
fn endpoint(value: &str) -> Result<String, String> {
    // Gateway supplies host[:port][/channel_id], never an arbitrary URL.
    let (authority, channel) = value
        .split_once('/')
        .map_or((value, None), |(host, path)| (host, Some(path)));
    let (host, port) = authority
        .split_once(':')
        .map_or((authority, None), |(h, p)| (h, Some(p)));
    if host.len() > 253
        || !host.ends_with(".discord.media")
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
        || port.is_some_and(|p| {
            !p.bytes().all(|b| b.is_ascii_digit())
                || p.parse::<u16>().ok().filter(|p| *p != 0).is_none()
        })
        || channel.is_some_and(|path| !valid_id(path))
    {
        return Err("Invalid Discord voice endpoint".into());
    }
    Ok(format!("wss://{value}/?v=8"))
}

enum Input {
    Frame(Option<capture::Frame>),
    /// A user whose remote camera must restart from a keyframe.
    Keyframe(u64),
    /// Our camera turned on or off.
    Camera,
    /// The users whose cameras are hidden changed.
    Hidden(BTreeSet<u64>),
}

async fn next_input(mode: &mut Mode, video_ready: bool) -> Input {
    Input::Frame(match mode {
        Mode::Voice {
            input,
            keyframes,
            camera,
            camera_frames,
            hidden,
            ..
        } => tokio::select! {
            frame = input.recv() => frame,
            frame = camera_frames.recv(), if video_ready => frame,
            Ok(()) = camera.changed() => return Input::Camera,
            Ok(()) = hidden.changed() => return Input::Hidden(hidden.borrow_and_update().clone()),
            Ok(()) = keyframes.changed() => return Input::Keyframe(*keyframes.borrow_and_update()),
        },
        Mode::GoLive {
            video, audio: None, ..
        } if video_ready => video.recv().await,
        Mode::GoLive {
            video,
            audio: Some(audio),
            ..
        } => {
            tokio::select! { frame = video.recv(), if video_ready => frame, frame = audio.recv() => frame }
        }
        Mode::GoLive { .. } => std::future::pending().await,
    })
}

// Audio and video have independent RTP sequence numbers, clocks and reports.
struct Sender {
    sequence: u16,
    origin: u32,
    timestamp: u32,
    last_pts: Option<u64>,
    last_media: Instant,
    packets: u64,
    octets: u64,
}
impl Sender {
    fn new() -> Self {
        let origin = OsRng.next_u32();
        Self {
            sequence: OsRng.next_u32() as u16,
            origin,
            timestamp: origin,
            last_pts: None,
            last_media: Instant::now(),
            packets: 0,
            octets: 0,
        }
    }

    fn timestamp_at(&self, now: Instant, codec: Codec) -> u32 {
        let elapsed =
            now.duration_since(self.last_media).as_micros() * u128::from(codec.clock()) / 1_000_000;
        self.timestamp.wrapping_add(elapsed as u32)
    }

    fn report(&self, ssrc: u32, timestamp: u32) -> Option<Vec<u8>> {
        (self.packets != 0).then(|| rtp::sender_report(ssrc, timestamp, self.packets, self.octets))
    }

    /// Repairs pass no timestamp and leave the media clock mapping alone.
    fn sent(&mut self, timestamp: Option<u32>, octets: usize) {
        if let Some(timestamp) = timestamp {
            self.timestamp = timestamp;
            self.last_media = Instant::now();
        }
        self.sequence = self.sequence.wrapping_add(1);
        self.packets = self.packets.saturating_add(1);
        self.octets = self.octets.saturating_add(octets as u64);
    }
}

struct Call<'a> {
    mode: Mode,
    credentials: &'a Credentials,
    status: Status,
    status_tx: watch::Sender<Status>,
    ws: Socket,
    resume_deadline: Option<Instant>,
    // Signaling and MLS.
    users: BTreeSet<String>,
    ssrc_users: BTreeMap<u32, u64>,
    unmapped_ssrcs: BTreeSet<u32>,
    /// Remote cameras by the SSRC of their received layer.
    cameras: BTreeMap<u32, camera::Camera>,
    /// Users whose cameras Discord's "Disable Video" hides locally.
    hidden: BTreeSet<u64>,
    sink_wants: Value,
    mls: Option<Mls>,
    external: Option<Vec<u8>>,
    group: u64,
    dave_ready: bool,
    /// True after a sole-member reset until another participant joins or MLS resumes.
    alone: bool,
    recoveries: u8,
    seq_ack: i64,
    heartbeat: Option<Duration>,
    next_heartbeat: Instant,
    ack: Option<(u64, Instant)>,
    negotiation_timeout: Duration,
    startup: Instant,
    // UDP transport.
    udp: Option<UdpSocket>,
    cipher: Option<rtp::Cipher>,
    discovered: bool,
    ssrc: u32,
    video_ssrc: Option<(u32, u32)>,
    // Go Live or camera sending.
    video_codec: Codec,
    /// The video last announced as active in a Video message.
    announced: Option<capture::VideoSettings>,
    /// A restarted camera's timestamps continue from the current RTP clock.
    rebase: bool,
    /// Discord wants no stream video for now.
    paused: bool,
    pacing: Option<(pacer::Pacer, rate::Rate)>,
    audio_sender: Sender,
    video_sender: Sender,
    rtx_sender: Sender,
    transport_sequence: u16,
    twcc: twcc::Twcc,
    need_keyframe: bool,
    last_keyframe_request: Option<Instant>,
    media_epoch: Option<u64>,
    next_report: Instant,
}

impl<'a> Call<'a> {
    async fn connect(
        c: &'a Credentials,
        mode: Mode,
        status_tx: watch::Sender<Status>,
    ) -> Result<Self, String> {
        let mut status = Status::default();
        let (video, video_codec, pacing) = match &mode {
            Mode::GoLive {
                settings,
                codecs,
                codec,
                ..
            } => {
                settings.validate()?;
                if codecs.is_empty() || codecs.contains(&Codec::Opus) {
                    return Err("Invalid stream video codecs".into());
                }
                let now = std::time::Instant::now();
                let rate = rate::Rate::new(settings.bitrate, now);
                status.video_bitrate = rate.bitrate();
                (
                    true,
                    *codec.borrow(),
                    Some((pacer::Pacer::new(rate.bitrate(), now), rate)),
                )
            }
            Mode::Voice { .. } => (false, Codec::H264, None),
        };
        let group = c
            .channel_id
            .parse::<u64>()
            .map_err(|_| "Invalid channel ID")?;
        if !valid_id(&c.user_id) || !valid_id(&c.server_id) {
            return Err("Malformed voice user ID".into());
        }
        if !(1..=4096).contains(&c.session_id.len()) || !(1..=4096).contains(&c.token.len()) {
            return Err("Invalid voice credentials".into());
        }
        let mut ws = open(&c.endpoint).await?;
        let kind = if video { "screen" } else { "video" };
        let identify = json!({"server_id":c.server_id,"channel_id":c.channel_id,"user_id":c.user_id,"session_id":c.session_id.as_str(),"token":c.token.as_str(),"max_dave_protocol_version":DAVE_PROTOCOL_VERSION,"video":true,"streams":[{"type":kind,"rid":"100","quality":100}]});
        event(&mut ws, 0, identify).await?;
        let negotiation_timeout = if video {
            Duration::from_secs(90)
        } else {
            DEADLINE
        };
        let now = Instant::now();
        let hidden = match &mode {
            Mode::Voice { hidden, .. } => hidden.borrow().clone(),
            Mode::GoLive { .. } => BTreeSet::new(),
        };
        Ok(Self {
            mode,
            hidden,
            users: BTreeSet::from([c.user_id.clone()]),
            credentials: c,
            status,
            status_tx,
            ws,
            resume_deadline: None,
            ssrc_users: BTreeMap::new(),
            unmapped_ssrcs: BTreeSet::new(),
            cameras: BTreeMap::new(),
            sink_wants: Value::Null,
            mls: None,
            external: None,
            group,
            dave_ready: false,
            alone: false,
            recoveries: 0,
            seq_ack: -1,
            heartbeat: None,
            next_heartbeat: now,
            ack: None,
            negotiation_timeout,
            startup: now + negotiation_timeout,
            udp: None,
            cipher: None,
            discovered: false,
            ssrc: 0,
            video_ssrc: None,
            video_codec,
            announced: None,
            rebase: false,
            paused: false,
            pacing,
            audio_sender: Sender::new(),
            video_sender: Sender::new(),
            rtx_sender: Sender::new(),
            transport_sequence: 1,
            twcc: twcc::Twcc::new(),
            need_keyframe: video,
            last_keyframe_request: None,
            media_epoch: None,
            next_report: now + Duration::from_secs(5),
        })
    }

    async fn run(mut self) -> Result<(), String> {
        let mut tick = time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut buffer = [0; 4096];
        loop {
            self.pacer_upkeep()?;
            let pacer = self.pacing.as_ref().map(|(pacer, _)| pacer);
            let deadline = pacer.and_then(|pacer| pacer.deadline(std::time::Instant::now()));
            // Propagate pacer pressure to raw-frame admission instead of dropping encoded references.
            let video_ready = pacer.is_none_or(pacer::Pacer::can_enqueue);
            tokio::select! {
                _ = when_some(deadline.map(|at| time::sleep_until(at.into()))) => self.send_video().await?,
                _ = tick.tick() => self.tick().await?,
                input = next_input(&mut self.mode, video_ready) => match input {
                    Input::Frame(frame) => self.send_frame(frame.ok_or("Media input ended")?).await?,
                    Input::Keyframe(user) => {
                        if let Some(camera) = self.cameras.values_mut().find(|camera| camera.user == user) {
                            camera.waiting = true;
                        }
                        self.request_camera_keyframes().await?;
                    }
                    Input::Camera => self.update_camera().await?,
                    Input::Hidden(hidden) => self.update_hidden(hidden).await?,
                },
                size = when_some(self.udp.as_ref().map(|udp| udp.recv(&mut buffer))) => {
                    let size = size.map_err(|_| "Voice UDP receive failed")?;
                    self.on_udp(&mut buffer[..size]).await?;
                }
                message = self.ws.next() => match message {
                    // 4015 means the voice server crashed. Other 4xxx codes end the session.
                    Some(Ok(Message::Close(Some(frame)))) if !matches!(u16::from(frame.code), 1000..=3999 | 4015) => {
                        return Err(format!("{SESSION_CLOSED} ({} {})", u16::from(frame.code), frame.reason));
                    }
                    Some(Ok(message)) if !message.is_close() => {
                        self.on_message(message).await?;
                        self.update_ready().await?;
                    }
                    _ => self.resume().await?,
                }
            }
        }
    }

    fn report(&self) {
        self.status_tx
            .send_if_modified(|previous| std::mem::replace(previous, self.status) != self.status);
    }

    /// UDP media, transport keys and DAVE state carry over, and Discord replays
    /// messages after `seq_ack`. A second drop before Resumed ends the call.
    async fn resume(&mut self) -> Result<(), String> {
        if self.resume_deadline.is_some() || self.udp.is_none() {
            return Err("Voice websocket disconnected".into());
        }
        self.ws = open(&self.credentials.endpoint).await?;
        let c = self.credentials;
        let resume = json!({"server_id":c.server_id,"session_id":c.session_id.as_str(),"token":c.token.as_str(),"seq_ack":self.seq_ack});
        event(&mut self.ws, 7, resume).await?;
        self.resume_deadline = Some(Instant::now() + DEADLINE);
        self.ack = None;
        self.next_heartbeat = Instant::now();
        Ok(())
    }

    fn media_ready(&self) -> bool {
        self.status.transport_ready && self.mls.as_ref().is_some_and(|m| m.ready)
    }

    async fn send_sealed(&mut self, header: &[u8], data: &[&[u8]]) -> Result<(), String> {
        let packet = self
            .cipher
            .as_mut()
            .ok_or("Transport key missing")?
            .seal(header, data)?;
        let udp = self.udp.as_ref().ok_or("UDP missing")?;
        udp.send(packet)
            .await
            .map_err(|_| "Voice UDP send failed")?;
        Ok(())
    }

    fn request_keyframe(&mut self) -> Result<(), String> {
        self.need_keyframe = true;
        self.last_keyframe_request = Some(Instant::now());
        let keyframes = match &self.mode {
            Mode::GoLive { keyframes, .. } => keyframes,
            Mode::Voice {
                camera_keyframes, ..
            } => camera_keyframes,
        };
        if let Err(TrySendError::Closed(())) = keyframes.try_send(()) {
            return Err("Keyframe request channel closed".into());
        }
        Ok(())
    }

    /// The video being sent: the stream, or our camera while it is on.
    fn video_settings(&self) -> Option<capture::VideoSettings> {
        match &self.mode {
            Mode::GoLive { settings, .. } => Some(*settings),
            Mode::Voice { camera, .. } => camera.borrow().then_some(CAMERA),
        }
    }

    /// Starts or stops sending our camera.
    async fn update_camera(&mut self) -> Result<(), String> {
        let Mode::Voice { camera, .. } = &mut self.mode else {
            return Ok(());
        };
        let on = *camera.borrow_and_update();
        if on == self.pacing.is_some() {
            return Ok(());
        }
        let now = std::time::Instant::now();
        self.pacing = on.then(|| {
            let rate = rate::Rate::new(CAMERA.bitrate, now);
            (pacer::Pacer::new(rate.bitrate(), now), rate)
        });
        self.status.video_bitrate = self.pacing.as_ref().map_or(0, |(_, rate)| rate.bitrate());
        self.report();
        self.need_keyframe = on;
        self.rebase = on;
        self.paused = false;
        self.announce_video().await
    }

    /// Sends a Video message the way Discord's client does: stopped video keeps
    /// its stream entry, inactive, with zero SSRCs.
    async fn announce_video(&mut self) -> Result<(), String> {
        let (Some((video, rtx)), Some(_)) = (self.video_ssrc, &self.cipher) else {
            return Ok(());
        };
        let current = self.video_settings();
        let Some(capture::VideoSettings {
            width,
            height,
            fps,
            bitrate,
            ..
        }) = current.or(self.announced)
        else {
            return Ok(());
        };
        let active = current.is_some();
        let (video_ssrc, rtx_ssrc) = if active { (video, rtx) } else { (0, 0) };
        event(&mut self.ws, 12, json!({"audio_ssrc":self.ssrc,"video_ssrc":video_ssrc,"rtx_ssrc":rtx_ssrc,"streams":[{"type":"video","rid":"100","ssrc":video,"rtx_ssrc":rtx,"active":active,"quality":100,"max_bitrate":bitrate,"max_framerate":fps,"max_resolution":{"type":"fixed","width":width,"height":height}}]})).await?;
        self.announced = current;
        Ok(())
    }

    /// Adopts Discord's send codec and asks capture to switch when it differs.
    fn select_codec(&mut self, name: Option<&str>) -> Result<(), String> {
        let Mode::GoLive { codecs, codec, .. } = &self.mode else {
            return Ok(());
        };
        let selected = codecs
            .iter()
            .copied()
            .find(|codec| Some(codec_name(*codec)) == name)
            .ok_or("Discord selected an unoffered video codec")?;
        codec.send_if_modified(|current| std::mem::replace(current, selected) != selected);
        if selected != self.video_codec {
            self.video_codec = selected;
            self.clear_video();
            self.request_keyframe()?;
        }
        Ok(())
    }

    /// Drops queued and repairable video.
    fn clear_video(&mut self) {
        if let Some((pacer, _)) = &mut self.pacing {
            pacer.clear(std::time::Instant::now());
        }
    }

    fn pacer_upkeep(&mut self) -> Result<(), String> {
        let now = std::time::Instant::now();
        let ready = self.media_ready();
        let epoch = self.mls.as_ref().map(|m| m.generation);
        let restart = epoch != self.media_epoch || !ready;
        let Some((pacer, rate)) = &mut self.pacing else {
            return Ok(());
        };
        if restart {
            pacer.clear(now);
            rate.clear();
            self.media_epoch = epoch;
            self.need_keyframe = true;
        }
        self.need_keyframe |= pacer.expire(now);
        let changed = if restart || self.paused {
            None
        } else {
            rate.update(now)
        };
        self.set_bitrate(changed);
        let throttled = self
            .last_keyframe_request
            .is_some_and(|last| last.elapsed() < Duration::from_secs(1));
        if ready && (restart || (!self.paused && self.need_keyframe && !throttled)) {
            self.request_keyframe()?;
        }
        Ok(())
    }

    async fn send_video(&mut self) -> Result<(), String> {
        // Drain earned tokens per wake, without imposing a timer wait on every packet.
        // The token bucket still limits bursts, and the batch bounds time away from audio.
        for _ in 0..64 {
            let (pacer, _) = self.pacing.as_mut().ok_or("Video pacer missing")?;
            let Some(packet) = pacer.pop(std::time::Instant::now()) else {
                break;
            };
            let (video, rtx) = self.video_ssrc.ok_or("Video SSRC missing")?;
            let repair = packet.original_sequence.is_some();
            let (sender, ssrc) = if repair {
                (&mut self.rtx_sender, rtx)
            } else {
                (&mut self.video_sender, video)
            };
            let sequence = sender.sequence;
            sender.sent(
                (!repair).then_some(packet.timestamp),
                packet.payload().len() + 2 * usize::from(repair),
            );
            let (header, size) = rtp::video_header(
                sequence,
                ssrc,
                self.video_codec,
                matches!(self.mode, Mode::GoLive { .. }),
                self.transport_sequence,
                &packet,
            );
            self.transport_sequence = self.transport_sequence.wrapping_add(1);
            self.send_sealed(&header[..16], &[&header[16..size], packet.payload()])
                .await?;
            let (pacer, rate) = self.pacing.as_mut().ok_or("Video pacer missing")?;
            if !repair {
                rate.sent();
            }
            pacer.sent(sequence, packet, std::time::Instant::now());
        }
        Ok(())
    }

    async fn tick(&mut self) -> Result<(), String> {
        let now = Instant::now();
        if self.resume_deadline.is_some_and(|deadline| now >= deadline) {
            return Err("Voice websocket resume timed out".into());
        }
        if (self.users.len() == 1 || self.alone)
            && self
                .mls
                .as_ref()
                .is_some_and(|m| !m.ready && m.pending.is_none())
        {
            self.startup = now + self.negotiation_timeout;
        }
        let stalled = self
            .mls
            .as_ref()
            .and_then(|m| m.pending)
            .is_some_and(|p| now.duration_since(p.1) > DEADLINE);
        if (!self.media_ready() && now >= self.startup) || stalled {
            return Err("Encrypted voice negotiation timed out".into());
        }
        if let Some(interval) = self.heartbeat {
            if self.ack.is_some_and(|(_, sent)| {
                now.duration_since(sent) >= interval + Duration::from_secs(5)
            }) {
                return Err("Voice heartbeat ACK timed out".into());
            }
            if now >= self.next_heartbeat && self.ack.is_none() {
                let clock = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| "Invalid system clock")?;
                let nonce = clock.as_millis() as u64;
                event(&mut self.ws, 3, json!({"t":nonce,"seq_ack":self.seq_ack})).await?;
                self.ack = Some((nonce, now));
                self.next_heartbeat = now + interval;
            }
        }
        while let Some(feedback) = self.twcc.feedback(self.ssrc) {
            self.send_sealed(&feedback[..8], &[&feedback[8..]]).await?;
        }
        if now >= self.next_report {
            let (video, rtx) = self.video_ssrc.unwrap_or((self.ssrc, self.ssrc));
            let audio_time = self.audio_sender.timestamp_at(now, Codec::Opus);
            let video_time = self.video_sender.timestamp_at(now, self.video_codec);
            let reports = [
                self.audio_sender.report(self.ssrc, audio_time),
                self.video_sender.report(video, video_time),
                self.rtx_sender.report(rtx, video_time),
            ];
            if reports.iter().all(Option::is_none) && self.cipher.is_some() {
                self.send_sealed(&rtp::receiver_report(self.ssrc), &[])
                    .await?;
            }
            for report in reports.into_iter().flatten() {
                self.send_sealed(&report[..8], &[&report[8..]]).await?;
            }
            self.next_report = now + Duration::from_secs(5);
        }
        if self.media_ready() {
            self.announce().await?;
        }
        self.request_camera_keyframes().await?;
        self.report();
        Ok(())
    }

    /// Sends picture loss indications for cameras waiting on a keyframe.
    async fn request_camera_keyframes(&mut self) -> Result<(), String> {
        if !self.media_ready() {
            return Ok(());
        }
        let now = Instant::now();
        let due: Vec<_> = self
            .cameras
            .iter_mut()
            .filter(|(_, camera)| !self.hidden.contains(&camera.user))
            .filter_map(|(&ssrc, camera)| camera.request_keyframe(now).then_some(ssrc))
            .collect();
        for ssrc in due {
            let pli = rtp::picture_loss(self.ssrc, ssrc);
            self.send_sealed(&pli[..8], &[&pli[8..]]).await?;
        }
        Ok(())
    }

    /// Sends a changed Speaking flag and returns whether voice may be sent.
    async fn announce(&mut self) -> Result<bool, String> {
        let Mode::Voice { speaking, .. } = &mut self.mode else {
            return Ok(true);
        };
        // A mute during the write is announced too, before any send is allowed.
        while speaking.has_changed().unwrap_or(false) {
            let on = u8::from(*speaking.borrow_and_update());
            event(
                &mut self.ws,
                5,
                json!({"speaking":on,"delay":0,"ssrc":self.ssrc}),
            )
            .await?;
        }
        Ok(*speaking.borrow())
    }

    async fn send_frame(&mut self, frame: capture::Frame) -> Result<(), String> {
        let video = frame.codec != Codec::Opus;
        let limit = if video { 1024 * 1024 } else { 4096 };
        if frame.data.is_empty() || frame.data.len() > limit {
            return Err("Invalid encoded media frame size".into());
        }
        // A stopped camera's queued frames are dropped.
        if !self.media_ready() || (video && self.pacing.is_none()) {
            return Ok(());
        }
        // Paused, or capture is still switching to Discord's codec.
        if video && (self.paused || frame.codec != self.video_codec) {
            self.need_keyframe = true;
            return Ok(());
        }
        // Audio queued before a mute is dropped, and an unmute is announced before it sends.
        if !video && !self.announce().await? {
            return Ok(());
        }
        if video && self.need_keyframe {
            if !frame.keyframe {
                return Ok(());
            }
            self.need_keyframe = false;
        }
        if video && std::mem::take(&mut self.rebase) {
            let now = Instant::now();
            let sender = &mut self.video_sender;
            let ticks =
                u128::from(frame.pts.nseconds()) * u128::from(frame.codec.clock()) / 1_000_000_000;
            sender.origin = sender
                .timestamp_at(now, frame.codec)
                .wrapping_sub(ticks as u32);
            sender.last_pts = None;
        }
        let (sender, step, ssrc) = if video {
            (
                &mut self.video_sender,
                1_000_000,
                self.video_ssrc.ok_or("Video SSRC missing")?.0,
            )
        } else {
            (&mut self.audio_sender, 20_000_000, self.ssrc)
        };
        let pts = match sender.last_pts {
            Some(previous) if frame.pts.nseconds() <= previous => previous.saturating_add(step),
            _ => frame.pts.nseconds(),
        };
        sender.last_pts = Some(pts);
        let ticks = u128::from(pts) * u128::from(frame.codec.clock()) / 1_000_000_000;
        let timestamp = sender.origin.wrapping_add(ticks as u32);
        // WebRTC rewrites SPS restrictions before DAVE decryption. Make
        // that edit before authentication so receivers leave the SPS intact.
        let plain = match frame.codec {
            Codec::H264 => annex_b::normalize_h264(&frame.data)?,
            _ => Cow::Borrowed(frame.data.as_slice()),
        };
        // Encrypt the whole frame before adding any RTP descriptors.
        let mls = self.mls.as_mut().ok_or("DAVE missing")?;
        let data = mls.encrypt(frame.codec, &plain)?;
        if video {
            let limit = pacer::MAX_PAYLOAD;
            let payloads = if frame.codec == Codec::Av1 {
                av1::payloads(data, frame.keyframe, limit)?
            } else {
                annex_b::payloads(data, frame.codec, limit)?
            };
            let (pacer, _) = self.pacing.as_mut().ok_or("Video pacer missing")?;
            if !pacer.enqueue(
                timestamp,
                frame.keyframe,
                payloads,
                std::time::Instant::now(),
            ) {
                self.need_keyframe = true;
            }
            return Ok(());
        }
        if data.len() > rtp::MTU - 32 {
            return Err("Opus frame exceeds transport MTU".into());
        }
        // Audio never waits behind the video pacer or its repair budget.
        let sender = &mut self.audio_sender;
        let header = rtp::header(
            sender.sequence,
            timestamp,
            ssrc,
            sender.packets == 0,
            rtp::OPUS_PT,
        );
        sender.sent(Some(timestamp), data.len());
        let packet = self
            .cipher
            .as_mut()
            .ok_or("Transport key missing")?
            .seal(&header, &[data])?;
        let udp = self.udp.as_ref().ok_or("UDP missing")?;
        udp.send(packet)
            .await
            .map_err(|_| "Voice UDP send failed")?;
        Ok(())
    }

    async fn on_udp(&mut self, packet: &mut [u8]) -> Result<(), String> {
        if !self.discovered {
            return self.on_discovery(packet).await;
        }
        let Some(cipher) = &self.cipher else {
            return Ok(());
        };
        if packet.len() >= 8 && packet[0] >> 6 == 2 && (192..=223).contains(&packet[1]) {
            if let Some(rtcp) = cipher.open(packet, 8) {
                self.on_rtcp(rtcp)?;
            }
            return Ok(());
        }
        let Mode::Voice { output, .. } = &self.mode else {
            return Ok(());
        };
        let Some(clear) = rtp::clear_len(packet) else {
            return Ok(());
        };
        let Some(packet) = cipher.open(packet, clear) else {
            return Ok(());
        };
        let (header, plain) = packet.split_at(clear);
        let ssrc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        if let Some(sequence) = rtp::transport_sequence(header, plain) {
            self.twcc.record(sequence, ssrc, std::time::Instant::now());
        }
        let Some(payload) = rtp::payload(header, plain) else {
            return Ok(());
        };
        match header[1] & 127 {
            rtp::OPUS_PT => {}
            kind if kind == rtp::payload_types(Codec::H264).0 => {
                return self.on_camera(header, payload).await;
            }
            _ => return Ok(()),
        }
        let Some(&user) = self.ssrc_users.get(&ssrc) else {
            if self.unmapped_ssrcs.insert(ssrc) {
                eprintln!("Dropping audio from unmapped SSRC {ssrc}");
            }
            return Ok(());
        };
        let Some(mls) = self.mls.as_mut() else {
            return Ok(());
        };
        // Playback receives a plain RTP header without extensions or padding.
        let mut rtp_header: [u8; 12] = header[..12].try_into().unwrap();
        rtp_header[0] = 0x80;
        let packet = if payload.is_empty() {
            rtp_header.to_vec()
        } else {
            let Some(packet) = mls.decrypt_voice(user, payload, rtp_header) else {
                return Ok(());
            };
            packet
        };
        // Playback is polled alongside transport and can drain a full queue once this send yields.
        let frame = ReceivedFrame { user, ssrc, packet };
        output
            .send(frame)
            .await
            .map_err(|_| "Playback queue closed".into())
    }

    async fn on_camera(&mut self, header: &[u8], payload: &[u8]) -> Result<(), String> {
        let ssrc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        let (Mode::Voice { video, .. }, Some(camera), Some(mls)) =
            (&self.mode, self.cameras.get_mut(&ssrc), self.mls.as_mut())
        else {
            return Ok(());
        };
        if self.hidden.contains(&camera.user) {
            return Ok(());
        }
        let sequence = u16::from_be_bytes([header[2], header[3]]);
        let timestamp = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        camera.push(sequence, timestamp, header[1] & 0x80 != 0, payload);
        while let Some(frame) = camera.pop(Instant::now()) {
            let Some(data) = mls.decrypt_video(camera.user, &frame.data) else {
                camera.waiting = true;
                continue;
            };
            let received = ReceivedVideo::Frame {
                user: camera.user,
                first: !camera.started,
                keyframe: frame.keyframe,
                timestamp: frame.timestamp,
                data,
            };
            match video.try_send(received) {
                Ok(()) => camera.started = true,
                Err(TrySendError::Full(_)) => camera.waiting = true,
                Err(TrySendError::Closed(_)) => return Err("Camera queue closed".into()),
            }
        }
        if camera.waiting {
            self.request_camera_keyframes().await?;
        }
        Ok(())
    }

    /// Follows a remote user's Video message the way Discord's client does: the
    /// camera is on while `video_ssrc` is nonzero, and its best layer is requested.
    async fn on_video(&mut self, d: &Value) -> Result<(), String> {
        // Users already in the call may announce their audio SSRC only here.
        if d["audio_ssrc"].as_u64().is_some_and(|ssrc| ssrc != 0) {
            self.map_ssrc(d, int(d, "audio_ssrc")?)?;
        }
        let user = id(&d["user_id"])?;
        if !matches!(self.mode, Mode::Voice { .. })
            || user == self.credentials.user_id
            || !self.users.contains(&user)
        {
            return Ok(());
        }
        let user = user.parse::<u64>().map_err(|_| "Malformed voice user ID")?;
        let mut layers = Vec::new();
        if d["video_ssrc"].as_u64().is_some_and(|ssrc| ssrc != 0) {
            for stream in d["streams"].as_array().into_iter().flatten().take(8) {
                let Some(ssrc) = stream["ssrc"].as_u64().and_then(|s| u32::try_from(s).ok()) else {
                    continue;
                };
                if ssrc != 0 && ssrc != self.ssrc {
                    layers.push((stream["quality"].as_u64().unwrap_or(100), ssrc));
                }
            }
            if layers.is_empty() {
                layers.push((100, int(d, "video_ssrc")?));
            }
        }
        layers.sort_unstable();
        let selected = layers.pop().map(|(_, ssrc)| ssrc);
        let layers = layers.into_iter().map(|(_, ssrc)| ssrc).collect();
        let current = self
            .cameras
            .iter()
            .find(|(_, camera)| camera.user == user)
            .map(|(&ssrc, _)| ssrc);
        match (current, selected) {
            (Some(current), Some(selected)) if current == selected => {
                self.cameras.get_mut(&current).unwrap().layers = layers;
            }
            (current, Some(selected)) => {
                if let Some(current) = current {
                    self.cameras.remove(&current);
                }
                self.cameras
                    .insert(selected, camera::Camera::new(user, layers));
            }
            (Some(_), None) => self.end_camera(user).await?,
            (None, None) => {}
        }
        self.update_sink_wants().await
    }

    /// Like Discord's client, stops receiving hidden cameras. A shown camera
    /// restarts from a keyframe.
    async fn update_hidden(&mut self, hidden: BTreeSet<u64>) -> Result<(), String> {
        for camera in self.cameras.values_mut() {
            if self.hidden.contains(&camera.user) && !hidden.contains(&camera.user) {
                *camera = camera::Camera::new(camera.user, std::mem::take(&mut camera.layers));
            }
        }
        self.hidden = hidden;
        self.update_sink_wants().await?;
        self.request_camera_keyframes().await
    }

    async fn end_camera(&mut self, user: u64) -> Result<(), String> {
        let Mode::Voice { video, .. } = &self.mode else {
            return Ok(());
        };
        let before = self.cameras.len();
        self.cameras.retain(|_, camera| camera.user != user);
        if self.cameras.len() != before {
            video
                .send(ReceivedVideo::Ended(user))
                .await
                .map_err(|_| "Camera queue closed")?;
        }
        Ok(())
    }

    /// Receives the best layer of each shown camera and no other layers.
    async fn update_sink_wants(&mut self) -> Result<(), String> {
        if !matches!(self.mode, Mode::Voice { .. }) {
            return Ok(());
        }
        let mut wants = json!({"any":100});
        for (ssrc, camera) in &self.cameras {
            let shown = !self.hidden.contains(&camera.user);
            wants[ssrc.to_string()] = json!(100 * u8::from(shown));
            for layer in &camera.layers {
                wants[layer.to_string()] = json!(0);
            }
        }
        if wants != self.sink_wants {
            event(&mut self.ws, 15, wants.clone()).await?;
            self.sink_wants = wants;
        }
        Ok(())
    }

    async fn on_discovery(&mut self, packet: &[u8]) -> Result<(), String> {
        if packet.len() != 74
            || packet[..4] != [0, 2, 0, 70]
            || packet[4..8] != self.ssrc.to_be_bytes()
        {
            return Ok(());
        }
        let address = &packet[8..72];
        let end = address
            .iter()
            .position(|b| *b == 0)
            .ok_or("Invalid UDP discovery response")?;
        let address = std::str::from_utf8(&address[..end])
            .ok()
            .and_then(|address| address.parse::<IpAddr>().ok())
            .ok_or("Invalid UDP discovery address")?;
        let port = u16::from_be_bytes([packet[72], packet[73]]);
        if port == 0 {
            return Err("Invalid UDP discovery port".into());
        }
        let mut codecs =
            vec![json!({"name":"opus","type":"audio","priority":1000,"payload_type":rtp::OPUS_PT})];
        let encode: &[Codec] = match &self.mode {
            Mode::GoLive { codecs, .. } => codecs,
            Mode::Voice { .. } => &[Codec::H264],
        };
        // Discord prefers lower priorities. Voice sends and receives H.264 cameras.
        for (index, codec) in [Codec::Av1, Codec::H265, Codec::H264]
            .into_iter()
            .filter(|codec| *codec == Codec::H264 || encode.contains(codec))
            .enumerate()
        {
            let (media, rtx) = rtp::payload_types(codec);
            codecs.push(json!({"name":codec_name(codec),"type":"video","priority":(index + 1) * 1000,"payload_type":media,"rtx_payload_type":rtx,"encode":encode.contains(&codec),"decode":codec == Codec::H264}));
        }
        let data = json!({"address":address.to_string(),"port":port,"mode":rtp::MODE});
        event(
            &mut self.ws,
            1,
            json!({"protocol":"udp","data":data,"codecs":codecs}),
        )
        .await?;
        self.discovered = true;
        Ok(())
    }

    fn on_rtcp(&mut self, rtcp: &[u8]) -> Result<(), String> {
        let (Some((video, _)), Some(_)) = (self.video_ssrc, &self.pacing) else {
            return Ok(());
        };
        let Some(feedback) = rtp::feedback(rtcp, video) else {
            return Ok(());
        };
        let now = std::time::Instant::now();
        let (pacer, rate) = self.pacing.as_mut().ok_or("Video pacer missing")?;
        // Repeated PLIs must not discard the keyframe already in flight or its repairs.
        let resend = feedback.keyframe && !self.need_keyframe && !pacer.has_keyframe(now);
        rate.lost(pacer.request(&feedback.nacks, now));
        let changed = feedback
            .receiver_bitrate
            .and_then(|bitrate| rate.receiver(bitrate, now));
        self.set_bitrate(changed);
        if resend {
            self.request_keyframe()?;
        }
        Ok(())
    }

    /// Pauses a stream at quality 0, otherwise follows the requested quality.
    fn on_sink_wants(&mut self, d: &Value) -> Result<(), String> {
        let (Some(settings), Some((video, _))) = (self.video_settings(), self.video_ssrc) else {
            return Ok(());
        };
        let maximum = settings.bitrate;
        let wants = [d[&video.to_string()].as_u64(), d["any"].as_u64()];
        let quality = if matches!(self.mode, Mode::Voice { .. }) {
            // Like Discord's client, a camera ignores zero wants and defaults to full quality.
            wants.into_iter().flatten().find(|&q| q > 0).unwrap_or(100)
        } else if let Some(quality) = wants.into_iter().flatten().next() {
            quality
        } else {
            return Ok(());
        };
        let paused = quality == 0;
        if paused != self.paused {
            self.paused = paused;
            if paused {
                self.clear_video();
            } else {
                self.request_keyframe()?;
            }
        }
        // Hiding the player is not evidence that the connection lost bandwidth.
        if paused {
            return Ok(());
        }
        // Rendered pixel counts guide layer selection, not bitrate for our fixed-size layer.
        let cap = (f64::from(maximum) * quality.min(100) as f64 / 100.0) as u32;
        let now = std::time::Instant::now();
        let changed = self
            .pacing
            .as_mut()
            .and_then(|(_, rate)| rate.set_cap(cap, now));
        self.set_bitrate(changed);
        Ok(())
    }

    /// Applies a changed send rate to the pacer and, through status, the encoder.
    fn set_bitrate(&mut self, bitrate: Option<u32>) {
        let (Some(bitrate), Some((pacer, _))) = (bitrate, &mut self.pacing) else {
            return;
        };
        pacer.set_bitrate(bitrate, std::time::Instant::now());
        self.status.video_bitrate = bitrate;
        self.report();
    }

    async fn on_message(&mut self, message: Message) -> Result<(), String> {
        match message {
            Message::Text(text) => self.on_text(&text).await,
            Message::Binary(bytes) => self.on_binary(&bytes).await,
            Message::Ping(bytes) => send(&mut self.ws, Message::Pong(bytes)).await,
            _ => Ok(()),
        }
    }

    async fn on_text(&mut self, text: &str) -> Result<(), String> {
        let payload: Value = serde_json::from_str(text).map_err(|_| "Malformed voice JSON")?;
        if let Some(seq) = payload["seq"].as_u64() {
            self.seq_ack = i64::try_from(seq).map_err(|_| "Invalid voice sequence")?;
        }
        let d = &payload["d"];
        match int::<u64>(&payload, "op")? {
            8 => {
                if self.heartbeat.is_some() && self.resume_deadline.is_none() {
                    return Err("Duplicate voice Hello".into());
                }
                let interval = d["heartbeat_interval"]
                    .as_f64()
                    .filter(|v| (100.0..=120_000.0).contains(v))
                    .ok_or("Invalid voice heartbeat interval")?;
                self.heartbeat = Some(Duration::from_secs_f64(interval / 1000.0));
                self.next_heartbeat = Instant::now();
            }
            6 => {
                if let Some((_, sent)) = self
                    .ack
                    .filter(|(nonce, _)| d["t"].as_u64() == Some(*nonce))
                {
                    self.ack = None;
                    self.status.ping = sent.elapsed().as_millis() as u32;
                    self.report();
                }
            }
            9 => self.resume_deadline = None,
            14 if self.pacing.is_some() => {
                if d["video_codec"].is_string() {
                    self.select_codec(d["video_codec"].as_str())?;
                }
                self.request_keyframe()?;
            }
            2 => self.on_ready(d).await?,
            4 => self.on_session(d).await?,
            11 => {
                let added = d["user_ids"].as_array().ok_or("Invalid recognized users")?;
                if added.len() > USERS {
                    return Err("Recognized user limit exceeded".into());
                }
                for value in added {
                    let user = id(value)?;
                    if user != self.credentials.user_id {
                        self.alone = false;
                    }
                    self.users.insert(user);
                }
                if self.users.len() > USERS {
                    return Err("Recognized user limit exceeded".into());
                }
            }
            13 => {
                let user = id(&d["user_id"])?;
                if user == self.credentials.user_id {
                    return Err("Local voice user disconnected".into());
                }
                self.users.remove(&user);
                let user = user.parse::<u64>().map_err(|_| "Malformed voice user ID")?;
                self.ssrc_users.retain(|_, u| *u != user);
                self.end_camera(user).await?;
                self.update_sink_wants().await?;
            }
            15 => self.on_sink_wants(d)?,
            5 => self.map_ssrc(d, int(d, "ssrc")?)?,
            12 => self.on_video(d).await?,
            21 => {
                let mls = self.mls.as_ref().ok_or("DAVE transition before session")?;
                if version(d, "protocol_version")? != mls.session.protocol_version().get() {
                    return Err("Unprepared DAVE version change".into());
                }
                let transition = int(d, "transition_id")?;
                self.begin_transition(transition).await?;
                // Discord can send a sole-member reset without a preceding client_disconnect.
                if transition == 0 && self.mls.as_ref().is_some_and(|m| !m.ready) {
                    self.alone = true;
                }
            }
            22 => {
                let transition = int(d, "transition_id")?;
                self.mls
                    .as_mut()
                    .ok_or("DAVE execute before session")?
                    .execute(transition)?;
            }
            24 => {
                self.mls.as_ref().ok_or("DAVE epoch before session")?;
                let version = version(d, "protocol_version")?;
                if int::<u64>(d, "epoch")? != 1 {
                    return Err("DAVE version migration unsupported".into());
                }
                self.alone = false;
                self.new_key_package(version).await?;
            }
            _ => {}
        }
        Ok(())
    }

    fn map_ssrc(&mut self, d: &Value, remote: u32) -> Result<(), String> {
        let user = id(&d["user_id"])?;
        if !self.users.contains(&user) {
            return Err("Unrecognized speaking user".into());
        }
        let user = user.parse::<u64>().map_err(|_| "Malformed voice user ID")?;
        self.ssrc_users.retain(|_, u| *u != user);
        if remote == self.ssrc || self.ssrc_users.contains_key(&remote) {
            return Err("Conflicting voice SSRC".into());
        }
        self.ssrc_users.insert(remote, user);
        self.unmapped_ssrcs.remove(&remote);
        Ok(())
    }

    async fn on_ready(&mut self, d: &Value) -> Result<(), String> {
        if self.udp.is_some() {
            return Err("Duplicate voice Ready".into());
        }
        let modes = d["modes"].as_array().ok_or("Missing transport modes")?;
        if !modes.iter().any(|m| m.as_str() == Some(rtp::MODE)) {
            return Err("AES256-GCM rtpsize unavailable".into());
        }
        self.ssrc = int(d, "ssrc")?;
        if self.ssrc == 0 {
            return Err("Invalid local SSRC".into());
        }
        let streams = d["streams"]
            .as_array()
            .filter(|streams| streams.len() <= 8)
            .ok_or("Missing allocated video streams")?;
        let mut allocated = streams
            .iter()
            .filter(|stream| stream["rid"].as_str() == Some("100"));
        let (video, rtx) = match allocated.next() {
            Some(stream) => (int(stream, "ssrc")?, int(stream, "rtx_ssrc")?),
            // Discord's client assumes these when Ready allocates no streams.
            None if streams.is_empty() => (self.ssrc.wrapping_add(1), self.ssrc.wrapping_add(2)),
            None => return Err("Missing allocated video RID".into()),
        };
        if allocated.next().is_some() {
            return Err("Duplicate allocated video RID".into());
        }
        if video == 0 || rtx == 0 || video == rtx || video == self.ssrc || rtx == self.ssrc {
            return Err("Invalid allocated video SSRCs".into());
        }
        self.video_ssrc = Some((video, rtx));
        let ip = d["ip"]
            .as_str()
            .and_then(|ip| ip.parse::<IpAddr>().ok())
            .ok_or("Invalid voice UDP address")?;
        let port = int(d, "port")?;
        if port == 0 || ip.is_unspecified() || ip.is_multicast() || ip.is_loopback() {
            return Err("Invalid voice UDP peer".into());
        }
        let local = if ip.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
        let socket = UdpSocket::bind(local)
            .await
            .map_err(|_| "Voice UDP bind failed")?;
        socket
            .connect(SocketAddr::new(ip, port))
            .await
            .map_err(|_| "Voice UDP connect failed")?;
        let mut discovery = [0; 74];
        discovery[..4].copy_from_slice(&[0, 1, 0, 70]);
        discovery[4..8].copy_from_slice(&self.ssrc.to_be_bytes());
        socket
            .send(&discovery)
            .await
            .map_err(|_| "UDP discovery send failed")?;
        self.udp = Some(socket);
        Ok(())
    }

    async fn on_session(&mut self, d: &Value) -> Result<(), String> {
        if !self.discovered || self.cipher.is_some() {
            return Err("Unexpected voice Session Description".into());
        }
        if d["mode"].as_str() != Some(rtp::MODE)
            || d["audio_codec"].as_str().is_some_and(|c| c != "opus")
        {
            return Err("Unsupported negotiated voice mode or codec".into());
        }
        self.select_codec(d["video_codec"].as_str())?;
        let key = d["secret_key"]
            .as_array()
            .filter(|a| a.len() == 32)
            .and_then(|key| {
                key.iter()
                    .map(|v| v.as_u64().and_then(|n| u8::try_from(n).ok()))
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or("Invalid transport key")?;
        self.cipher = Some(rtp::Cipher::new(&key)?);
        // Advertise before MLS readiness so an official viewer can join.
        self.announce_video().await?;
        let version = version(d, "dave_protocol_version")?;
        self.new_key_package(version).await
    }

    /// A fresh session clears the roster and regenerates the HPKE leaf.
    /// The call's shared signing identity survives independently.
    async fn new_key_package(&mut self, version: u16) -> Result<(), String> {
        let generation = self
            .mls
            .as_ref()
            .map_or(0, |mls| mls.generation.wrapping_add(1));
        let mut mls = Mls::new(
            &self.credentials.identity,
            self.group,
            version,
            self.external.as_deref(),
        )?;
        mls.generation = generation;
        let package = mls
            .session
            .create_key_package()
            .map_err(|_| "DAVE key package failed")?;
        self.mls = Some(mls);
        binary(&mut self.ws, 26, package).await
    }

    async fn begin_transition(&mut self, transition: u16) -> Result<(), String> {
        let mls = self.mls.as_mut().ok_or("DAVE missing")?;
        mls.prepare(transition)?;
        if transition != 0 {
            event(&mut self.ws, 23, json!({"transition_id":transition})).await?;
        }
        Ok(())
    }

    async fn on_binary(&mut self, bytes: &[u8]) -> Result<(), String> {
        if bytes.len() < 4 {
            return Err("Malformed binary voice message".into());
        }
        self.seq_ack = i64::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        let (op, data) = (bytes[2], &bytes[3..]);
        match op {
            25 => {
                if data.len() > 4096 || self.external.is_some() {
                    return Err("Invalid MLS external sender package".into());
                }
                self.external = Some(data.to_vec());
                if let Some(mls) = &mut self.mls {
                    mls.set_external_sender(data)?;
                }
                Ok(())
            }
            27 | 29 | 30 => self.on_mls(op, data).await,
            _ => Err("Unsupported binary voice opcode".into()),
        }
    }

    async fn on_mls(&mut self, op: u8, data: &[u8]) -> Result<(), String> {
        let recognized = self
            .users
            .iter()
            .map(|id| id.parse())
            .collect::<Result<Vec<u64>, _>>()
            .map_err(|_| "Malformed voice user ID")?;
        let mls = self.mls.as_mut().ok_or("MLS message before session")?;
        if !mls.external {
            return Err("MLS message before external sender".into());
        }
        if op == 27 {
            self.alone = false;
            // MLS state advances on commit, independently of the pending media-key switch.
            if let Some(commit) = mls.process_proposals(data, &recognized)? {
                binary(&mut self.ws, 28, commit).await?;
            }
            return Ok(());
        }
        if data.len() < 3 {
            return Err("Invalid MLS transition".into());
        }
        let transition = u16::from_be_bytes([data[0], data[1]]);
        let accepted = if op == 29 {
            mls.session.process_commit(&data[2..]).map_err(|_| ())
        } else {
            mls.session
                .process_welcome(&data[2..], Some(&recognized))
                .map(|()| true)
                .map_err(|_| ())
        };
        if matches!(accepted, Ok(false)) {
            return Ok(());
        }
        self.alone = false;
        if accepted.is_err() {
            event(&mut self.ws, 31, json!({"transition_id":transition})).await?;
            if self.recoveries >= 3 {
                return Err("MLS recovery budget exhausted".into());
            }
            self.recoveries += 1;
            let version = mls.session.protocol_version().get();
            self.new_key_package(version).await?;
            self.dave_ready = false;
            self.report();
            self.startup = Instant::now() + DEADLINE;
            return Ok(());
        }
        mls.update_roster(&recognized)?;
        self.begin_transition(transition).await
    }

    async fn update_ready(&mut self) -> Result<(), String> {
        let ready = self.mls.as_ref().is_some_and(|m| m.ready);
        if !ready && self.dave_ready {
            self.startup = Instant::now() + self.negotiation_timeout;
        }
        let transport = self.cipher.is_some() && self.discovered && self.heartbeat.is_some();
        if ready && transport {
            self.recoveries = 0;
        }
        if ready && transport && !(self.dave_ready && self.status.transport_ready) {
            let speaking = match &mut self.mode {
                Mode::Voice { speaking, .. } => Some(u8::from(*speaking.borrow_and_update())),
                Mode::GoLive { audio, .. } => {
                    let audio = audio.is_some();
                    self.request_keyframe()?;
                    audio.then_some(2)
                }
            };
            if let Some(speaking) = speaking {
                event(
                    &mut self.ws,
                    5,
                    json!({"speaking":speaking,"delay":0,"ssrc":self.ssrc}),
                )
                .await?;
            }
        }
        if ready != self.dave_ready || transport != self.status.transport_ready {
            self.dave_ready = ready;
            self.status.transport_ready = transport;
            self.report();
        }
        Ok(())
    }
}
