use crate::{
    capture::{Capture, ClockTime, Codec, Frame, ScreenSettings, VideoSettings},
    playback::{Playback, STREAM_AUDIO_BYTES},
    transport::{self, Credentials, Identity, Mode, ReceivedVideo},
};
use crate::{when_some, WebSocket};
use futures_util::{SinkExt, StreamExt};
use gstreamer as gst;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap},
    sync::atomic::Ordering,
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{self, Instant},
};
use tokio_tungstenite::tungstenite::{Bytes, Message};
use zeroize::Zeroizing;

const SPEAKING_LEVEL: u16 = 512;
/// Discord clients show a speaking ring while audio arrives, so frames stop after this much silence.
const SPEAKING_HOLD: Duration = Duration::from_millis(300);

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Voice {
    source: Option<String>,
    volume: Option<f64>,
    #[serde(default)]
    mute: bool,
    #[serde(default)]
    deaf: bool,
    output: String,
    output_volume: f64,
    #[serde(deserialize_with = "user_volumes")]
    users: HashMap<u64, f64>,
    /// Users whose camera Discord's "Disable Video" hides locally.
    #[serde(default, deserialize_with = "user_ids")]
    hidden: BTreeSet<u64>,
}

impl Voice {
    fn speaker_volume(&self) -> f64 {
        if self.deaf {
            0.0
        } else {
            self.output_volume
        }
    }
}

fn user_volumes<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<HashMap<u64, f64>, D::Error> {
    // Flattened fields lose serde_json's conversion of object keys to numeric IDs.
    HashMap::<String, f64>::deserialize(deserializer)?
        .into_iter()
        .map(|(user, volume)| Ok((user.parse().map_err(serde::de::Error::custom)?, volume)))
        .collect()
}

fn user_ids<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<BTreeSet<u64>, D::Error> {
    Vec::<String>::deserialize(deserializer)?
        .iter()
        .map(|user| user.parse().map_err(serde::de::Error::custom))
        .collect()
}

fn text(value: Value) -> Message {
    Message::Text(value.to_string().into())
}

fn device_error(output: &mpsc::Sender<Message>, error: String) {
    let _ = output.try_send(text(json!({"op":"deviceError", "error":error})));
}

fn microphone(
    source: Option<&str>,
    output: &mpsc::Sender<Message>,
) -> Result<(Capture, mpsc::Receiver<Frame>), String> {
    let Some(source) = source else {
        return Capture::audio("");
    };
    Capture::audio_device(source, false)
        .and_then(|device| Capture::audio(&device))
        .or_else(|error| {
            let capture = Capture::audio("")?;
            device_error(
                output,
                format!("{error}. Using the system default microphone."),
            );
            Ok(capture)
        })
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
enum Command {
    Connect {
        id: String,
        user: String,
        session: Zeroizing<String>,
        server: String,
        channel: String,
        token: Zeroizing<String>,
        endpoint: String,
        #[serde(default)]
        sending: bool,
        #[serde(flatten)]
        voice: Voice,
    },
    Stop {
        id: String,
    },
    Reconnect {
        id: String,
        endpoint: String,
        token: Zeroizing<String>,
    },
    Voice {
        id: String,
        #[serde(flatten)]
        voice: Voice,
    },
    PrepareShare {
        id: String,
        #[serde(flatten)]
        quality: ScreenSettings,
        audio: bool,
        replace: Option<String>,
    },
    CancelShare,
    /// Restarts `user`'s video from a keyframe: the local share, or a remote camera.
    Keyframe {
        id: String,
        user: String,
    },
    Camera {
        id: String,
        on: bool,
    },
    /// The next binary message is our camera's H.264 access unit, timed in microseconds.
    CameraFrame {
        id: String,
        keyframe: bool,
        timestamp: u64,
    },
}

struct Call {
    task: JoinHandle<()>,
    voice: watch::Sender<Voice>,
    keyframe: watch::Sender<u64>,
    capture: Option<mpsc::Sender<CaptureChange>>,
    camera: Option<Camera>,
}

/// Our camera's encoded frames from the browser, for a voice call.
struct Camera {
    on: watch::Sender<bool>,
    frames: mpsc::Sender<Frame>,
    /// A frame was lost, so later frames wait for a keyframe.
    waiting: bool,
}

impl Camera {
    fn push(
        &mut self,
        id: &str,
        keyframe: bool,
        timestamp: u64,
        data: Bytes,
        output: &mpsc::Sender<Message>,
    ) {
        if !*self.on.borrow() || data.is_empty() || (self.waiting && !keyframe) {
            return;
        }
        let Ok(data) = gst::Buffer::from_slice(data).into_mapped_buffer_readable() else {
            return;
        };
        let pts = ClockTime::from_useconds(timestamp.min(u64::MAX / 1_000_000));
        self.waiting = self
            .frames
            .try_send(Frame {
                codec: Codec::H264,
                pts,
                data,
                keyframe,
            })
            .is_err();
        if self.waiting {
            let _ = output.try_send(text(json!({"op":"cameraKeyframe", "id":id})));
        }
    }
}
impl Drop for Call {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Prepared {
    capture: Capture,
    frames: mpsc::Receiver<Frame>,
    video: VideoSettings,
    codecs: Vec<Codec>,
    expires: Instant,
    audio: bool,
}

enum CaptureChange {
    Prepared(Prepared),
    Reconnect {
        endpoint: String,
        token: Zeroizing<String>,
    },
}

async fn prepare(quality: ScreenSettings, audio: bool) -> Result<Prepared, String> {
    let (capture, frames, video) = Capture::screen(Codec::H264, quality).await?;
    let codecs = Codec::available()?;
    Ok(Prepared {
        capture,
        frames,
        video,
        codecs,
        expires: Instant::now() + Duration::from_secs(60),
        audio,
    })
}

type Picker = (String, Option<String>, JoinHandle<Result<Prepared, String>>);

async fn send(
    socket: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    message: Message,
) -> Result<(), String> {
    time::timeout(Duration::from_secs(2), socket.send(message))
        .await
        .map_err(|_| "Browser playback stalled")?
        .map_err(|_| "Browser connection closed".into())
}

pub async fn serve(socket: WebSocket) -> Result<(), String> {
    let (mut sending, mut incoming) = socket.split();
    let (output, mut outgoing) = mpsc::channel(64);
    let (finished, mut completions) =
        mpsc::channel::<(String, tokio::task::Id, Option<Prepared>, Option<String>)>(16);
    let mut calls = HashMap::<String, Call>::new();
    let mut identity = None;
    let mut prepared: Option<Prepared> = None;
    let mut picker: Option<Picker> = None;
    let mut stream_audio = None;
    let mut camera_frame = None;
    let result = async {
        send(&mut sending, Message::Text("{}".into())).await?;
        let mut tick = time::interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                message = incoming.next() => match message {
                    Some(Ok(Message::Text(message))) => {
                        match serde_json::from_str(&message).map_err(|_| "Invalid media command")? {
                            Command::Connect { id, user, session, server, channel, token, endpoint, sending: streaming, voice } => {
                                if id.is_empty() || id.len() > 64 || calls.contains_key(&id) || calls.len() >= 16 {
                                    return Err("Invalid media connection".into());
                                }
                                match &identity {
                                    Some((known, known_session, _)) if (known, known_session) != (&user, &session) => {
                                        return Err("Account or session changed".into());
                                    }
                                    Some(_) => {}
                                    None => identity = Some((user.clone(), session.clone(), Identity::new(&user)?)),
                                }
                                let capture = if streaming {
                                    let Some(capture) = prepared.take() else {
                                        send(&mut sending, text(json!({"op":"ended", "id":id, "error":"Select a screen before streaming"}))).await?;
                                        continue;
                                    };
                                    Some(capture)
                                } else { None };
                                let credentials = Credentials {
                                    identity: identity.as_ref().unwrap().2.clone(),
                                    user_id: user, session_id: session, server_id: server, channel_id: channel, token, endpoint,
                                };
                                let (voice, settings) = watch::channel(voice);
                                let (keyframe, _) = watch::channel(0);
                                let (replacement, replacements) = mpsc::channel(1);
                                let (audio, stream_samples) = mpsc::channel(3);
                                let (camera_on, camera_state) = watch::channel(false);
                                let (camera_frames, camera_input) = mpsc::channel(4);
                                let camera = (!streaming).then_some(Camera { on: camera_on, frames: camera_frames, waiting: true });
                                if !streaming {
                                    stream_audio = Some(audio);
                                }
                                let (output, finished, call_id, keyframes) = (output.clone(), finished.clone(), id.clone(), keyframe.clone());
                                let task = tokio::task::spawn_local(async move {
                                    let controls = Controls { voice: settings, keyframe: keyframes, capture: replacements, stream_samples,
                                        camera: Some((camera_state, camera_input)) };
                                    let (result, recovered) = run(credentials, capture, controls, &call_id, &output).await;
                                    let error = result.err();
                                    if let Some(error) = &error {
                                        eprintln!("Call {call_id} ended: {error}");
                                    }
                                    let _ = finished.send((call_id, tokio::task::id(), recovered, error)).await;
                                });
                                calls.insert(id, Call { task, voice, keyframe, capture: streaming.then_some(replacement), camera });
                            }
                            Command::Stop { id } => { calls.remove(&id); }
                            Command::Reconnect { id, endpoint, token } => {
                                if let Some(capture) = calls.get(&id).and_then(|call| call.capture.as_ref()) {
                                    let _ = capture.send(CaptureChange::Reconnect { endpoint, token }).await;
                                }
                            }
                            Command::Voice { id, voice } => {
                                if let Some(call) = calls.get(&id) { call.voice.send_replace(voice); }
                            }
                            Command::Keyframe { id, user } => {
                                if let (Some(call), Ok(user)) = (calls.get(&id), user.parse()) { call.keyframe.send_replace(user); }
                            }
                            Command::Camera { id, on } => {
                                if let Some(camera) = calls.get_mut(&id).and_then(|call| call.camera.as_mut()) {
                                    camera.on.send_replace(on);
                                    camera.waiting = true;
                                }
                            }
                            Command::CameraFrame { id, keyframe, timestamp } => camera_frame = Some((id, keyframe, timestamp)),
                            Command::PrepareShare { id, quality, audio, replace } => {
                                if let Some((_, _, task)) = picker.take() { task.abort(); }
                                prepared = None;
                                picker = Some((id, replace, tokio::task::spawn_local(prepare(quality, audio))));
                            }
                            Command::CancelShare => {
                                if let Some((_, _, task)) = picker.take() { task.abort(); }
                                prepared = None;
                            }
                        }
                    }
                    Some(Ok(Message::Binary(data))) if camera_frame.is_some() => {
                        let (id, keyframe, timestamp) = camera_frame.take().unwrap();
                        if let Some(camera) = calls.get_mut(&id).and_then(|call| call.camera.as_mut()) {
                            camera.push(&id, keyframe, timestamp, data, &output);
                        }
                    }
                    Some(Ok(Message::Binary(samples))) if samples.len() == STREAM_AUDIO_BYTES => {
                        if let Some(audio) = stream_audio.as_ref() {
                            let _ = audio.try_send(samples);
                        }
                    }
                    Some(Ok(Message::Ping(bytes))) => send(&mut sending, Message::Pong(bytes)).await?,
                    Some(Ok(Message::Close(_))) | None => break Ok(()),
                    Some(Err(_)) => break Err("Browser connection closed".into()),
                    _ => {},
                },
                Some(message) = outgoing.recv() => send(&mut sending, message).await?,
                Some((id, task, recovered, error)) = completions.recv() => {
                    if calls.get(&id).is_none_or(|call| call.task.id() != task) { continue; }
                    calls.remove(&id);
                    let recoverable = recovered.is_some() && prepared.is_none() && picker.is_none();
                    if let Some(mut recovered) = recovered.filter(|_| recoverable) {
                        recovered.expires = Instant::now() + Duration::from_secs(60);
                        prepared = Some(recovered);
                    }
                    let retry = !error.as_deref().is_some_and(|e| e.starts_with(transport::SESSION_CLOSED));
                    send(&mut sending, text(json!({"op":"ended", "id":id, "error":error, "recoverable":recoverable, "retry":retry}))).await?;
                }
                result = when_some(picker.as_mut().map(|(_, _, task)| task)) => {
                    let result = result.unwrap_or_else(|_| Err("Screen picker stopped".into()));
                    let (id, replace, _) = picker.take().unwrap();
                    let error = match (result, replace) {
                        (Ok(value), Some(target)) => {
                            let delivered = match calls.get(&target).and_then(|call| call.capture.as_ref()) {
                                Some(capture) => capture.send(CaptureChange::Prepared(value)).await.is_ok(),
                                None => false,
                            };
                            (!delivered).then(|| "Stream ended before the source changed".to_owned())
                        }
                        (Ok(value), None) => { prepared = Some(value); None }
                        (Err(error), _) => Some(error),
                    };
                    send(&mut sending, text(json!({"op":"prepared", "id":id, "error":error}))).await?;
                }
                frame = when_some(prepared.as_mut().map(|p| p.frames.recv())) => match (frame, &identity) {
                    (Some(frame), Some((_, _, identity))) => {
                        let user = identity.user_id;
                        let _ = output.try_reserve().map(|permit| permit.send(preview_frame(user, &frame)));
                    }
                    (Some(_), None) => {}
                    (None, _) => prepared = None,
                },
                _ = tick.tick() => {
                    let capture_error = prepared.as_ref().and_then(|p| p.capture.error()
                        .or_else(|| (p.expires <= Instant::now()).then(|| "Screen selection expired".into())));
                    if let Some(error) = capture_error {
                        prepared = None;
                        send(&mut sending, text(json!({"op":"captureEnded", "error":error}))).await?;
                    }
                }
            }
        }
    }
    .await;
    if let Some((_, _, task)) = picker {
        task.abort();
    }
    drop(calls);
    result
}

struct Controls {
    voice: watch::Receiver<Voice>,
    keyframe: watch::Sender<u64>,
    capture: mpsc::Receiver<CaptureChange>,
    stream_samples: mpsc::Receiver<Bytes>,
    camera: Option<(watch::Receiver<bool>, mpsc::Receiver<Frame>)>,
}

/// Runs media sessions until one ends, adopting replacement captures and
/// endpoints without ending the Discord stream. A failed stream returns its
/// capture when it can be reused.
async fn run(
    mut credentials: Credentials,
    mut prepared: Option<Prepared>,
    mut controls: Controls,
    id: &str,
    output: &mpsc::Sender<Message>,
) -> (Result<(), String>, Option<Prepared>) {
    let streaming = prepared.is_some();
    loop {
        let change = tokio::select! {
            result = run_session(id, &credentials, &mut prepared, controls.voice.clone(),
                &controls.keyframe, &mut controls.stream_samples, &mut controls.camera, output) => {
                let recoverable = matches!(&result, Err(error) if error != "Capture ended" && error != "Browser connection closed")
                    && prepared.as_ref().is_some_and(|p| p.capture.error().is_none());
                return (result, prepared.filter(|_| recoverable));
            }
            change = controls.capture.recv(), if streaming => change,
        };
        match change {
            None => return (Err("Stream controls closed".into()), None),
            Some(CaptureChange::Reconnect { endpoint, token }) => {
                credentials.endpoint = endpoint;
                credentials.token = token;
            }
            // The Discord stream stays open while its media session adopts the new source and quality.
            Some(CaptureChange::Prepared(next)) => {
                prepared = Some(next);
            }
        }
    }
}

// `run` keeps borrowing the capture control while a session runs.
#[allow(clippy::too_many_arguments)]
async fn run_session(
    id: &str,
    credentials: &Credentials,
    prepared: &mut Option<Prepared>,
    mut settings: watch::Receiver<Voice>,
    keyframe: &watch::Sender<u64>,
    stream_samples: &mut mpsc::Receiver<Bytes>,
    camera: &mut Option<(watch::Receiver<bool>, mpsc::Receiver<Frame>)>,
    output: &mpsc::Sender<Message>,
) -> Result<(), String> {
    let (status_tx, mut status_rx) = watch::channel(transport::Status::default());
    let mut current = settings.borrow_and_update().clone();
    let (received, mut frames) = mpsc::channel(16);
    let (camera_tx, mut cameras) = mpsc::channel(8);
    let (codec_tx, mut codec_rx) =
        watch::channel(prepared.as_ref().map_or(Codec::H264, |p| p.video.codec));
    let (keyframe_tx, mut keyframe_rx) = mpsc::channel(1);
    let (voice_tx, voice_rx) = watch::channel(!current.mute && !current.deaf);
    let (hidden_tx, hidden) = watch::channel(current.hidden.clone());
    let (send, input) = mpsc::channel(4);
    let user = credentials.identity.user_id;
    let mut voice_capture = None;
    let mut audio_capture = None;
    let mut playback = None;
    let mode = if let Some(p) = prepared.as_ref() {
        output
            .send(packet(4, 0, user, 0, &[]))
            .await
            .map_err(|_| "Browser connection closed")?;
        let _ = p.capture.request_keyframe();
        let audio = if p.audio {
            let (capture, input) = Capture::share_audio().await?;
            audio_capture = Some(capture);
            Some(input)
        } else {
            None
        };
        Mode::GoLive {
            settings: p.video,
            codecs: p.codecs.clone(),
            codec: codec_tx,
            video: input,
            audio,
            keyframes: keyframe_tx,
        }
    } else {
        let (source, volume, device) = (
            current.source.clone(),
            current.volume.unwrap_or(1.0),
            current.output.clone(),
        );
        let output = output.clone();
        let (mic, mut native) = tokio::task::spawn_blocking(move || {
            let capture = microphone(source.as_deref(), &output)?;
            capture.0.set_audio_volume(volume)?;
            let playback = Playback::new(&device).or_else(|error| {
                if device.is_empty() {
                    return Err(error);
                }
                device_error(
                    &output,
                    format!("{error}. Using the system default speaker."),
                );
                Playback::new("")
            })?;
            Ok::<_, String>((capture, playback))
        })
        .await
        .map_err(|_| "Microphone setup failed")??;
        native.set_volume(current.speaker_volume(), &current.users);
        playback = Some(native);
        voice_capture = Some(mic);
        let (camera, camera_frames) = camera.take().ok_or("Camera controls missing")?;
        Mode::Voice {
            input,
            output: received,
            video: camera_tx,
            keyframes: keyframe.subscribe(),
            speaking: voice_rx,
            camera,
            camera_frames,
            camera_keyframes: keyframe_tx,
            hidden,
        }
    };
    let streaming = matches!(&mode, Mode::GoLive { .. });
    let transport = transport::run(credentials, mode, status_tx);
    tokio::pin!(transport);
    let started = Instant::now();
    let mut offset = ClockTime::ZERO;
    let mut last_pts = ClockTime::ZERO;
    let mut shown = Vec::new();
    let mut preview_waiting = false;
    let mut pending_frame = None;
    // Camera video waits for browser capacity here, so a slow browser fills the
    // camera queue and costs keyframes instead of delaying received voice.
    let mut pending_video = None;
    let mut bitrate = 0;
    let mut recovery_requests = keyframe.subscribe();
    let mut heard = None;
    let mut tick = time::interval(Duration::from_millis(100));
    let preview = |frame: &Frame| {
        output
            .try_reserve()
            .map(|permit| permit.send(preview_frame(user, frame)))
            .is_ok()
    };
    loop {
        let (capture, capture_frames) = match prepared.as_mut() {
            Some(p) => (&mut p.capture, &mut p.frames),
            None => voice_capture
                .as_mut()
                .map(|(mic, frames)| (mic, frames))
                .unwrap(),
        };
        tokio::select! {
            biased;
            result = &mut transport => return result,
            changed = status_rx.changed() => {
                changed.map_err(|_| "Media status closed")?;
                let status = *status_rx.borrow_and_update();
                if status.video_bitrate != bitrate && (status.video_bitrate != 0 || !streaming) {
                    bitrate = status.video_bitrate;
                    if streaming {
                        capture.set_video_bitrate(bitrate)?;
                    } else {
                        let message = text(json!({"op":"cameraBitrate", "id":id, "bitrate":bitrate}));
                        output.send(message).await.map_err(|_| "Browser connection closed")?;
                    }
                }
                let state = text(json!({"op":"state", "id":id, "ready":status.transport_ready, "ping":status.ping}));
                output.send(state).await.map_err(|_| "Browser connection closed")?;
            }
            changed = settings.changed(), if !streaming => {
                changed.map_err(|_| "Voice controls closed")?;
                let next = settings.borrow_and_update().clone();
                if next.source != current.source {
                    let (source, notices) = (next.source.clone(), output.clone());
                    let replacement = tokio::task::spawn_blocking(move || microphone(source.as_deref(), &notices))
                        .await
                        .map_err(|_| "Microphone setup failed")?;
                    match replacement {
                        Ok((replacement, receiver)) => {
                            let now = ClockTime::from_nseconds(started.elapsed().as_nanos() as u64);
                            offset = now.max(last_pts + ClockTime::from_mseconds(20));
                            *capture = replacement;
                            *capture_frames = receiver;
                        }
                        Err(error) => device_error(output, format!("{error}. Previous microphone remains active.")),
                    }
                }
                capture.set_audio_volume(next.volume.unwrap_or(1.0))?;
                if let Some(mut native) = playback.take() {
                    if next.output != current.output {
                        let device = next.output.clone();
                        let (returned, result) = tokio::task::spawn_blocking(move || {
                            let result = native.set_device(&device);
                            (native, result)
                        }).await.map_err(|_| "Speaker change failed")?;
                        native = returned;
                        if let Err(error) = result {
                            device_error(output, error);
                        }
                    }
                    native.set_volume(next.speaker_volume(), &next.users);
                    playback = Some(native);
                }
                // Remember the request so mute/volume updates do not reopen unavailable hardware.
                current = next;
                voice_tx.send_replace(!current.mute && !current.deaf);
                hidden_tx.send_if_modified(|hidden| std::mem::replace(hidden, current.hidden.clone()) != current.hidden);
            }
            permit = send.reserve(), if pending_frame.is_some() => {
                permit.map_err(|_| "Media sender closed")?.send(pending_frame.take().unwrap());
            }
            frame = capture_frames.recv(), if pending_frame.is_none() => {
                let mut frame = frame.ok_or("Capture ended")?;
                if streaming {
                    if frame.codec != *codec_rx.borrow() { continue; }
                    if !preview_waiting || frame.keyframe {
                        preview_waiting = !preview(&frame);
                        if preview_waiting { let _ = capture.request_keyframe(); }
                    }
                    pending_frame = Some(frame);
                } else if *voice_tx.borrow() {
                    if capture.peak.swap(0, Ordering::Relaxed) > SPEAKING_LEVEL {
                        heard = Some(Instant::now());
                    }
                    if !heard.is_some_and(|t| t.elapsed() < SPEAKING_HOLD) {
                        continue;
                    }
                    frame.pts += offset;
                    last_pts = frame.pts;
                    if let Err(mpsc::error::TrySendError::Closed(_)) = send.try_send(frame) {
                        return Err("Media sender closed".into());
                    }
                }
            }
            frame = frames.recv(), if !streaming => {
                playback.as_mut().unwrap().push(frame.ok_or("Media receiver closed")?)?;
            }
            permit = output.reserve(), if pending_video.is_some() => {
                permit.map_err(|_| "Browser connection closed")?.send(pending_video.take().unwrap());
            }
            video = cameras.recv(), if !streaming && pending_video.is_none() => {
                pending_video = Some(match video.ok_or("Media receiver closed")? {
                    ReceivedVideo::Frame { user, first, keyframe, timestamp, data } => {
                        if first {
                            output.send(packet(4, 0, user, 0, &[])).await.map_err(|_| "Browser connection closed")?;
                        }
                        let seconds = ((u128::from(timestamp) << 32) / 90_000) as u64;
                        packet(2, u8::from(keyframe), user, seconds, &data)
                    }
                    ReceivedVideo::Ended(user) => text(json!({"op":"cameraEnded", "id":id, "user":user.to_string()})),
                });
            }
            Some(samples) = stream_samples.recv(), if !streaming => {
                if let Err(error) = playback.as_mut().unwrap().push_stream(samples).await {
                    device_error(output, format!("Could not play received stream audio. {error}"));
                }
            }
            Ok(()) = codec_rx.changed(), if streaming => {
                pending_frame = None;
                let codec = *codec_rx.borrow_and_update();
                if let Err(error) = capture.set_codec(codec) {
                    prepared.take();
                    return Err(error);
                }
                if let Some(p) = prepared.as_mut() {
                    p.video.codec = codec;
                }
                preview_waiting = true;
                output.send(packet(4, 0, user, 0, &[])).await.map_err(|_| "Browser connection closed")?;
            }
            Ok(()) = recovery_requests.changed(), if streaming => {
                preview_waiting = true;
                let _ = capture.request_keyframe();
            }
            Some(()) = keyframe_rx.recv() => {
                if streaming {
                    let _ = capture.request_keyframe();
                } else {
                    output.send(text(json!({"op":"cameraKeyframe", "id":id}))).await.map_err(|_| "Browser connection closed")?;
                }
            }
            _ = tick.tick() => {
                if let Some(error) = capture.error() {
                    prepared.take();
                    return Err(error);
                }
                if let Some(error) = audio_capture.as_ref().and_then(Capture::error) {
                    return Err(error);
                }
                if let Some(native) = playback.as_mut() {
                    if let Some(error) = native.error() { return Err(error); }
                    if let Some(error) = native.stream_error() {
                        device_error(output, format!("Could not play received stream audio. {error}"));
                    }
                    let mut speakers = native.speakers();
                    if *voice_tx.borrow() && heard.is_some_and(|t| t.elapsed() < SPEAKING_HOLD) {
                        speakers.push(user);
                    }
                    speakers.sort_unstable();
                    if speakers != shown {
                        if let Ok(permit) = output.try_reserve() {
                            let users: Vec<_> = speakers.iter().map(u64::to_string).collect();
                            permit.send(text(json!({"op":"speakers", "users":users, "id":id})));
                            shown = speakers;
                        }
                    }
                }
            }
        }
    }
}

/// A binary browser message: kind, flags, user, 32.32 fixed-point seconds, then data.
fn packet(kind: u8, flags: u8, user: u64, timestamp: u64, data: &[u8]) -> Message {
    let mut bytes = Vec::with_capacity(18 + data.len());
    bytes.extend_from_slice(&[kind, flags]);
    bytes.extend_from_slice(&user.to_be_bytes());
    bytes.extend_from_slice(&timestamp.to_be_bytes());
    bytes.extend_from_slice(data);
    Message::Binary(bytes.into())
}

fn preview_frame(user: u64, frame: &Frame) -> Message {
    let codec = match frame.codec {
        Codec::H265 => 2,
        Codec::Av1 => 4,
        _ => 0,
    };
    let timestamp = ((u128::from(frame.pts.nseconds()) << 32) / 1_000_000_000) as u64;
    packet(
        2,
        codec | u8::from(frame.keyframe),
        user,
        timestamp,
        &frame.data,
    )
}
