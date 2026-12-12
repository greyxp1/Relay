/*
 * Sharing shortcuts and preview cleanup adapted from Equicord.
 * Copyright (c) 2024–2025 Vendicated and contributors
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
import { definePluginSettings } from "@api/Settings";
import definePlugin, { OptionType } from "@utils/types";
import { find, findByCodeLazy } from "@webpack";
import { ApplicationStreamingStore, ChannelActions, ChannelStore, FluxDispatcher, MediaEngineStore, React, RTCConnectionStore, SelectedChannelStore, showToast, UserStore, VoiceStateStore } from "@webpack/common";
import { BrowserPlayback, type StreamOutput } from "./playback";
import { closeShareDialog, getShareQuality, RelaySettings, saveShareQuality, selectShare } from "./share";
import workerSource from "file://audio-bridge.js";
import streamAudioSource from "file://stream-audio.js";
import videoWorkerSource from "file://video-worker.js";

type RTC = {
    userId: string;
    sessionId: string;
    guildId?: string;
    channelId: string;
    trueChannelId: string;
    trueServerId: string;
    context: string;
    state: string;
    endpoint: string | null;
    token: string | null;
    _channelId: string;
    _nextChannelId?: string;
    _destroyed: boolean;
    _connectCompletedTime: number;
    _mediaEngineConnectionId: string | null;
    _connection: { pc: RTCPeerConnection; assignedStreams?: Map<string, { ssrc: number }> } | null;
    _goLiveQualityManager?: { stopStream(): void; update(): void };
    _hasEverConnected: boolean;
    _connecting: boolean;
    _backoff: { succeed(): void };
    _cleanupSocket(): void;
    _cancelReconnect(): void;
    _scheduleReconnect(): void;
    setState(state: string): void;
    isStreamSender(): boolean;
    getMediaStreamKey(): string;
    getExtraConnectionOptions(): { streamUserId?: string };
    emit(event: string, ...args: unknown[]): void;
    _handlePing(ping: number): void;
};

type Connection = { id: string; rtc: RTC; owner?: string; source?: string; ready: boolean; started: boolean; ended?: boolean };
type Screen = { stream: MediaStream; id: string };
type Watch = { ssrc: number; recovering: boolean; timer?: ReturnType<typeof setTimeout> };
type Camera = { connection: Connection; device: string; stream?: MediaStream; encoded?: MediaStreamTrack; id?: string };
declare const MediaStreamTrackProcessor: new (init: { track: MediaStreamTrack }) => { readable: ReadableStream<VideoFrame> };

const settings = definePluginSettings({
    autoShare: { type: OptionType.BOOLEAN, description: "Start sharing with saved settings when joining voice", hidden: true, default: false },
    preferences: { type: OptionType.COMPONENT, component: (): React.ReactNode => React.createElement(RelaySettings, { settings }) },
});
const connections = new Map<RTC, Connection>();
const stopStream = findByCodeLazy('type:"STREAM_STOP"');
const startStream = findByCodeLazy('type:"STREAM_START"');
const screens = new Map<string, Screen>();
const streamOutputs = new Set<StreamOutput>();
const watched = new Map<RTC, Watch>();
let playback: BrowserPlayback | undefined;
let starting: Promise<BrowserPlayback> | undefined;
let active = false;
let speakingTimer: ReturnType<typeof setInterval> | undefined;
let lastSpeakers = new Set<string>();
let captureTrack: MediaStreamTrack | undefined;
let camera: Camera | undefined;
let preparing: { id: string; resolve: () => void; reject: (error: Error) => void } | undefined;
let originalCapture: typeof navigator.mediaDevices.getDisplayMedia;
let registry: { add: (stream: MediaStream) => string; remove: (id: string) => void };
let urls: string[] = [];
let automaticCapture = false;
let sharing = false;

function toast(text: string) { showToast({ text }); }
function send(message: object) { playback?.socket?.postMessage(JSON.stringify(message)); }
function blob(source: string) {
    const url = URL.createObjectURL(new Blob([source], { type: "text/javascript" }));
    urls.push(url);
    return url;
}
function fail(message: string) {
    if (!active) return;
    preparing?.reject(new Error(message));
    preparing = undefined;
    for (const connection of connections.values()) {
        connection.ready = false;
        connection.rtc.setState("RTC_DISCONNECTED");
    }
    showToast({ text: "Relay: " + message, variant: "critical" });
    closePlayback();
    for (const connection of connections.values()) {
        if (!connection.rtc.isStreamSender()) connection.rtc._scheduleReconnect();
    }
}
function closePlayback() {
    closeShareDialog();
    preparing?.reject(new DOMException("Voice disconnected", "AbortError"));
    preparing = undefined;
    clearInterval(speakingTimer);
    speakingTimer = undefined;
    stopCamera();
    const current = playback;
    playback = undefined;
    starting = undefined;
    endCapture();
    current?.close();
    for (const output of streamOutputs) output.updateAudioElement();
    for (const owner of [...screens.keys()]) removeScreen(owner);
    for (const url of urls) URL.revokeObjectURL(url);
    urls = [];
    for (const user of lastSpeakers) FluxDispatcher.dispatch({ type: "SPEAKING", context: "default", userId: user, speakingFlags: 0 });
    lastSpeakers.clear();
}
function control(message: any) {
    if (message.op === "deviceError") { toast("Relay: " + message.error); return; }
    if (message.op === "cameraError") {
        stopCamera();
        toast("Relay: Camera encoding failed. " + message.error);
        disableCamera();
        return;
    }
    if (message.op === "captureEnded") {
        endCapture();
        if (message.error) toast("Relay: " + message.error);
        return;
    }
    if (message.op === "prepared") {
        if (!preparing || preparing.id !== message.id) return;
        const pending = preparing;
        preparing = undefined;
        if (message.error) pending.reject(new Error(message.error));
        else pending.resolve();
        return;
    }
    const connection = [...connections.values()].find(c => c.id === message.id);
    if (!connection) return;
    if (message.op === "cameraEnded") removeScreen(message.user);
    else if (message.op === "cameraBitrate") playback?.socket.postMessage({ cameraBitrate: message.bitrate });
    else if (message.op === "cameraKeyframe") playback?.socket.postMessage({ cameraKeyframe: true });
    else if (message.op === "speakers") {
        const speakers = new Set<string>(message.users);
        for (const user of new Set([...speakers, ...lastSpeakers])) {
            if (speakers.has(user) === lastSpeakers.has(user)) continue;
            const flags = speakers.has(user) ? 1 : 0;
            connection.rtc.emit("speaking", user, flags);
            FluxDispatcher.dispatch({ type: "SPEAKING", context: "default", userId: user, speakingFlags: flags });
        }
        lastSpeakers = speakers;
    } else if (message.op === "ended") {
        const recoverable = !connection.rtc.isStreamSender() || !!message.recoverable;
        const wasReady = connection.ready;
        connection.ended = true;
        if (!connection.owner) removeCameras(connection.rtc);
        if (connection.rtc.isStreamSender() && !recoverable) endCapture();
        connection.ready = false;
        connection.rtc.setState("RTC_DISCONNECTED");
        if (recoverable) connection.rtc._scheduleReconnect();
        if (message.error && (!recoverable || !wasReady)) toast("Relay: " + message.error);
        syncCamera();
    } else if (message.op === "state") {
        const ready = !!message.ready;
        if (ready !== connection.ready) {
            connection.ready = ready;
            if (ready) {
                connection.rtc._backoff.succeed();
                connection.rtc._connectCompletedTime = performance.now();
                connection.rtc._hasEverConnected = true;
                connection.rtc._connecting = false;
                const screen = connection.owner && screens.get(connection.owner);
                if (screen) connection.rtc.emit("video", connection.rtc.guildId, connection.rtc.channelId, connection.owner, screen.id, connection.rtc.trueServerId);
            }
            connection.rtc.setState(ready ? "RTC_CONNECTED" : "RTC_CONNECTING");
            if (ready && !connection.started) {
                connection.started = true;
                if (connection.rtc.context === "default" && settings.store.autoShare) queueMicrotask(() => plugin.share(true));
                syncCamera();
            }
        }
        if (ready) connection.rtc._handlePing(message.ping);
    }
}
// A stream connection shows its owner's preview. The voice connection shows remote cameras.
function emitVideo(owner: string, id: string | null) {
    for (const { rtc, owner: sender } of connections.values()) {
        if (sender ? sender === owner : owner !== rtc.userId) rtc.emit("video", rtc.guildId, rtc.channelId, owner, id, rtc.trueServerId);
    }
}
function screenStream(owner: string, stream: MediaStream) {
    let screen = screens.get(owner);
    if (!screen) {
        stream = stream.clone();
        screen = { stream, id: registry.add(stream) };
        screens.set(owner, screen);
        emitVideo(owner, screen.id);
    }
    return screen;
}
function removeScreen(owner: string) {
    playback?.removeScreen(owner);
    const screen = screens.get(owner);
    if (!screen) return;
    screens.delete(owner);
    registry.remove(screen.id);
    screen.stream.getTracks().forEach(track => track.stop());
    emitVideo(owner, null);
}
function removeCameras(rtc: RTC) {
    for (const owner of [...screens.keys()]) if (owner !== rtc.userId) removeScreen(owner);
}
async function ensurePlayback() {
    if (starting) return starting;
    starting = (async () => {
        const current = new BrowserPlayback((message, owner, recover) => {
            if (playback !== current) return;
            if (recover && owner) {
                const connection = [...connections.values()].find(c => c.owner === owner) ?? [...connections.values()].find(c => !c.owner);
                if (connection) send({ op: "keyframe", id: connection.id, user: owner });
            } else if (message) {
                if (owner) toast("Relay: " + message);
                else fail(message);
            }
        }, {
            url: "ws://127.0.0.1:38446/media",
            worker: blob(workerSource),
            streamAudio: () => blob(streamAudioSource),
            audioError: error => toast(`Relay: Could not isolate received stream audio. ${error}`),
            control: message => { if (playback === current) control(message); },
            frame: (owner, stream) => { if (playback === current) screenStream(owner, stream); },
        });
        playback = current;
        try {
            await current.start();
        } catch {
            if (playback === current) closePlayback();
            else current.close();
            throw new Error("Could not connect to the companion. Check that Relay is running.");
        }
        if (playback !== current) return current;
        for (const output of streamOutputs) output.updateAudioElement();
        speakingTimer = setInterval(() => {
            if (captureTrack?.readyState === "ended") {
                send({ op: "cancelShare" });
                captureTrack = undefined;
            }
        }, 50);
        return current;
    })();
    return starting;
}
function discordAudioDevice(input: boolean): string {
    const id = input ? MediaEngineStore.getInputDeviceId() : MediaEngineStore.getOutputDeviceId();
    if (!id || id === "default") return "";
    const devices = input ? MediaEngineStore.getInputDevices() : MediaEngineStore.getOutputDevices();
    // Browser device IDs are origin-specific. The companion resolves unique OS device names.
    return devices[id]?.name || id;
}
function voiceState() {
    const users: Record<string, number> = {};
    const hidden: string[] = [];
    const store = MediaEngineStore as unknown as { isLocalVideoDisabled(user: string): boolean };
    for (const state of Object.values(VoiceStateStore.getVoiceStatesForChannel(SelectedChannelStore.getVoiceChannelId()) ?? {})) {
        const volume = voiceVolume(state.userId);
        if (volume !== 1) users[state.userId] = volume;
        if (store.isLocalVideoDisabled(state.userId)) hidden.push(state.userId);
    }
    return { source: discordAudioDevice(true) || null, volume: MediaEngineStore.getInputVolume() / 100,
        mute: MediaEngineStore.isMute(), deaf: MediaEngineStore.isDeaf(),
        output: discordAudioDevice(false), outputVolume: MediaEngineStore.getOutputVolume() / 100,
        users, hidden };
}
function voiceVolume(user: string) {
    return MediaEngineStore.isLocalMute(user) ? 0 : MediaEngineStore.getLocalVolume(user) / 100;
}
// Discord's browser engine opens the camera only for its own voice connection, which Relay replaces.
function syncCamera() {
    const voice = [...connections.values()].find(connection => !connection.owner && connection.started && !connection.ended);
    const store = MediaEngineStore as unknown as { isVideoEnabled(): boolean; getMediaEngine(): { getVideoInputDeviceId(): string } };
    const device = voice && playback && store.isVideoEnabled() ? store.getMediaEngine().getVideoInputDeviceId() : undefined;
    if (camera?.connection === voice && camera?.device === device) return;
    stopCamera();
    if (!voice || !device || device === "disabled") return;
    const current: Camera = camera = { connection: voice, device };
    // An ideal device ID can select a different, busy camera. Only fall back if the selected device is missing.
    navigator.mediaDevices.getUserMedia({ audio: false, video: { width: 1280, deviceId: { exact: device } } }).catch(error => {
        if (error?.name !== "OverconstrainedError") throw error;
        return navigator.mediaDevices.getUserMedia({ audio: false, video: { width: 1280 } });
    }).then(stream => {
        if (camera !== current || !playback) { stream.getTracks().forEach(track => track.stop()); return; }
        const [track] = stream.getVideoTracks();
        const { rtc } = voice;
        current.stream = stream;
        current.encoded = track.clone();
        current.id = registry.add(stream);
        rtc.emit("video", rtc.guildId, rtc.channelId, rtc.userId, current.id, rtc.trueServerId);
        track.addEventListener("ended", () => { if (camera === current) disableCamera(); });
        send({ op: "camera", id: voice.id, on: true });
        const { readable } = new MediaStreamTrackProcessor({ track: current.encoded });
        playback.socket.postMessage({ camera: readable, id: voice.id, frameRate: track.getSettings().frameRate ?? 30 }, [readable]);
    }).catch(error => {
        if (camera !== current) return;
        camera = undefined;
        toast("Relay: Could not start the camera. " + (error?.message ?? error));
        disableCamera();
    });
}
function disableCamera() {
    FluxDispatcher.dispatch({ type: "MEDIA_ENGINE_SET_VIDEO_ENABLED", enabled: false });
}
function stopCamera() {
    const current = camera;
    camera = undefined;
    if (!current?.stream) return;
    playback?.socket.postMessage({ camera: null });
    send({ op: "camera", id: current.connection.id, on: false });
    current.encoded?.stop();
    current.stream.getTracks().forEach(track => track.stop());
    registry.remove(current.id);
    const { rtc } = current.connection;
    rtc.emit("video", rtc.guildId, rtc.channelId, rtc.userId, null, rtc.trueServerId);
}
function syncVoice() {
    syncCamera();
    if (!playback) return;
    const state = voiceState();
    const source = JSON.stringify(state);
    for (const connection of connections.values()) {
        if (!connection.owner && source !== connection.source) { send({ op: "voice", id: connection.id, ...state }); connection.source = source; }
    }
}

async function nativeCapture(options?: DisplayMediaStreamOptions): Promise<MediaStream> {
    const current = playback;
    if (!current || !plugin.captures()) {
        return originalCapture.call(navigator.mediaDevices, options);
    }
    if (preparing) throw new DOMException("A screen picker is already open", "InvalidStateError");
    const changing = [...connections.values()].find(connection => connection.rtc.isStreamSender());
    const initial = { ...getShareQuality(), autoShare: settings.store.autoShare };
    const interactive = !automaticCapture;
    const { autoShare, ...quality } = interactive ? await selectShare(initial, !!changing) : initial;
    if (playback !== current || current.closed || !plugin.captures()) throw new DOMException("Voice disconnected", "AbortError");
    if (preparing) throw new DOMException("A screen picker is already open", "InvalidStateError");
    if (quality.audio) current.requireStreamIsolation();
    const id = crypto.randomUUID();
    await new Promise<void>((resolve, reject) => {
        preparing = { id, resolve, reject };
        send({ op: "prepareShare", id, ...quality, replace: changing?.id });
    });
    // Discord uses this track for source lifetime and preview. Native media owns encoding.
    let stream: MediaStream;
    try {
        const owner = UserStore.getCurrentUser().id;
        stream = screenStream(owner, current.screen(owner).stream).stream.clone();
    } catch (error) {
        send({ op: "cancelShare" });
        throw error;
    }
    const track = stream.getVideoTracks()[0];
    if (!track) { send({ op: "cancelShare" }); throw new Error("Native preview is unavailable"); }
    if (interactive) {
        saveShareQuality(quality);
        settings.store.autoShare = autoShare;
    }
    captureTrack?.stop();
    captureTrack = track;
    track.addEventListener("ended", () => { if (captureTrack === track) send({ op: "cancelShare" }); }, { once: true });
    return stream;
}

function receiveStats(report: RTCStatsReport, track?: MediaStreamTrack) {
    let bytes = 0, packets = 0, video = 0;
    report.forEach(stat => {
        if (stat.type === "transport") { bytes += stat.bytesReceived ?? 0; packets += stat.packetsReceived ?? 0; }
        else if (stat.type === "inbound-rtp" && stat.trackIdentifier === track?.id) video = stat.packetsReceived ?? 0;
    });
    return { bytes, packets, video };
}
// Discord's browser receiver sometimes gets no video on the MID created when a watched stream resumes.
// Requesting the stream again assigns a fresh MID, which recovers it like another resume does.
async function checkStream(rtc: RTC, watch: Watch) {
    const { ssrc, timer } = watch;
    const retry = !watch.recovering;
    watch.recovering = false;
    const connection = rtc._connection;
    const assigned = connection?.assignedStreams;
    if (!assigned) return;
    const stall = () => {
        if (watched.get(rtc) !== watch || watch.timer !== timer || rtc._connection !== connection || rtc.state !== "RTC_CONNECTED"
            || document.hidden || (ApplicationStreamingStore.getActiveStreamForStreamKey(rtc.getMediaStreamKey()) as { state?: string } | null)?.state === "PAUSED") return;
        const mid = [...assigned].find(([, stream]) => stream.ssrc === ssrc)?.[0];
        const track = connection.pc.getTransceivers().find(transceiver => transceiver.mid === mid)?.receiver.track;
        if (!track || track.muted) return { mid, track };
    };
    if (!stall()) return;
    const before = receiveStats(await connection.pc.getStats());
    await new Promise(resolve => setTimeout(resolve, 1000));
    const report = await connection.pc.getStats();
    const stalled = stall();
    if (!stalled) return;
    const after = receiveStats(report, stalled.track);
    const bytes = after.bytes - before.bytes, packets = after.packets - before.packets;
    console.warn(`[Relay] Watched stream video stalled${retry ? ", requesting it again" : " after recovery"}`, { mid: stalled.mid, ssrc,
        transportBytes: bytes, transportPackets: packets, avgPacketBytes: packets && Math.round(bytes / packets),
        inboundVideoPackets: after.video, trackMuted: stalled.track?.muted });
    const manager = rtc._goLiveQualityManager;
    if (!retry || !manager) return;
    manager.stopStream();
    watch.recovering = true;
    // Discord's request state decides whether the stream should resume, even if the tab was hidden meanwhile.
    setTimeout(() => { if (!rtc._destroyed) manager.update(); }, 1000);
}

function endCapture() {
    const track = captureTrack;
    captureTrack = undefined;
    if (track) { send({ op: "cancelShare" }); track.stop(); track.dispatchEvent(new Event("ended")); }
    for (const { rtc } of [...connections.values()]) {
        if (rtc.isStreamSender()) stopStream(rtc.getMediaStreamKey());
    }
}

const plugin = definePlugin({
    name: "Relay",
    description: "Uses the local Relay companion for voice and screen sharing.",
    authors: [{ name: "greyxp1", id: 1233920168196046892n }],
    settings,
    dependencies: ["EquicordToolbox"],
    patches: [{
        find: '"RTCConnectionStatus"',
        replacement: {
            match: /(text:)(\i)(,textVariant:\i,hasVideo:\i,className:\i\[\i\],hasConnectedChannel:null!=(\i))/,
            replace: "$1$self.voiceStatus($2,$4)$3",
        },
    }, {
        find: '"RTCConnectionMenu"',
        replacement: {
            match: /(style:\{paddingTop:4,height:"auto"\},className:\i\.\i\[\i\],children:)(\i)/,
            replace: "$1$self.voiceStatus($2)",
        },
    }, {
        find: "RTCConnection.connect(...): Attempting to connect on destroyed instance.",
        group: true,
        replacement: [
            { match: /connect\((\i),(\i)\)\{/, replace: "connect($1,$2){if($self.handles(this))return $self.connect(this,$1,$2);" },
            { match: /destroy\(\)\{(?=if\(this\.logger\.info\("Destroy RTCConnection"\))/, replace: "destroy(){$self.disconnect(this);" },
            {
                match: /(_goLiveQualityManager\.on\(\i\.\i,\(\i,\i,(\i)\)=>\{this\._connection\?\.createUser\(\i,\i,\2\))/,
                replace: "$1,$self.watchStream(this,$2)",
            },
            { match: /reconnect=\(\)=>\{/, replace: "reconnect=()=>{if($self.owns(this))return $self.connect(this,this.endpoint?.replace(/^wss?:\\/\\//,'').replace(/\\/$/,''),this.token);" },
        ],
    }, {
        find: "BaseWebRTCConnection.createOutput: ignoring track being torn down",
        group: true,
        replacement: [{
            match: /(\),)(\i)\.addTrack\((\i)\)(?=\}destroyOutput\()/,
            replace: '$1this.context==="stream"?$self.addStreamTrack($2,$3):$2.addTrack($3)',
        }, {
            match: /(updateAudioElement\(\)\{)(?=let \i=this\.audioElement)/,
            replace: "$1if($self.routeStreamOutput(this))return;",
        }, {
            match: /(\i\.srcObject=this\.stream),this\.playAudio\((\i)\),(this\.audioElement=\i,this\.updateAudioElement\(\))/,
            replace: "$1,$3,this.playAudio($2)",
        }, {
            match: /(\bremoveTrack\(\i\)\{return this\.stream\.removeTrack\(\i\),)/,
            replace: "$1$self.routeStreamOutput(this),",
        }, {
            match: /(\bdestroy\(\)\{)(?=this\.audioElement\?\.pause\(\))/,
            replace: "$1$self.removeStreamOutput(this);",
        }],
    }, {
        // Discord answers H.264 with constrained baseline, even when Chromium offers baseline first.
        find: ";level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
        replacement: {
            match: /(function \i\((\i),(\i),\i,(\i),\i\)\{let \i=)\2\.find\((\i)=>\5\.codec===\4\)/,
            replace: "$1$self.videoCodec($2,$3,$4)",
        },
    }, {
        find: ";level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
        group: true,
        replacement: [{
            // Advertise AV1 when Chromium includes it in its SDP offer.
            match: /(\[(?:\i\.\i\.H265,)?)(\i\.\i)\.H264,/g,
            replace: '$1"AV1",$2.H264,',
        }, {
            match: /(\i)\.setRemoteDescription\((\i)\)(?=\}catch\(\i\)\{this\.logger\.warn\(`Failed to set remote answer)/,
            replace: "$1.setRemoteDescription($self.videoAnswer($2,this.pc.localDescription))",
        }, {
            match: /new Worker\((new URL\("\/assets\/"\+\i\.u\(\d+\),\i\.b\)),(Object\.assign\(\{\},\{name:"encryption-worker"\},\{type:void 0\}\))\)/,
            replace: "$self.encryptionWorker($1,$2)",
        }],
    }, {
        // Browser audio starts disabled after reload. Native voice does not need that activation.
        find: 'static displayName="MediaEngineStore"',
        replacement: {
            match: /isEnabled\(\)\{return /,
            replace: "isEnabled(){return $self.usesNativeVoice()||",
        },
    }, {
        // Native voice can unmute before Discord finishes loading the icon animation.
        find: '"lottie_hover_multiple_loop"',
        group: true,
        replacement: [{
            match: /play:(\i)=>\{if\(null==(\i)\.current\)return;let (\i)=null==(\i)\.current;if\(\4\.current=\1,/,
            replace: "play:$1=>{let $3=null==$4.current;$4.current=$1;if(null==$2.current)return;if(",
        }, {
            match: /((\i)\.current\?\?.+?initialSegment:)(\i)/,
            replace: "$1null!=$2.current&&$3?[$3[1]-1,$3[1]]:$3",
        }],
    }, {
        find: 'static displayName="ApplicationStreamingSettingsStore"',
        replacement: [{
            match: /(\i\.\i)\.PRESET_VIDEO,(\i=)(\i\.\i)\.RESOLUTION_720,(\i=)(\i\.\i)\.FPS_30/,
            replace: "$1.PRESET_CUSTOM,$2$3.RESOLUTION_SOURCE,$4$5.FPS_60",
        }, {
            // Relay saves native quality before Discord registers its preview track.
            match: /(MEDIA_ENGINE_SET_GO_LIVE_SOURCE:function\(\i\)\{)/,
            replace: "$1if($self.captures())return!1;",
        }],
    }, {
        find: ".getDesktopSource(",
        replacement: {
            match: /(\(0,\i\.\i\)\(\{preset:\i\.\i\.PRESET_CUSTOM,resolution:\i\.height,frameRate:\i\.\i\.FPS_30,soundshareEnabled:!0\}\))(?=,\i\.\i\.getMediaEngine\(\)\.getDesktopSource)/,
            replace: "$self.captures()||$1",
        },
    }, {
        find: "ApplicationStreamPreviewUploadManager",
        replacement: { match: /removeAttribute\("srcObject"\)(?<=(\i)\..+?)/, replace: "pause(),$1.srcObject=null" },
    }, {
        find: "DISCONNECT_FROM_VOICE_CHANNEL]",
        replacement: { match: /\[\i\.\i\.DISCONNECT_FROM_VOICE_CHANNEL/,
            replace: '["RELAY_SCREEN_SHARE"]:{onTrigger(){$self.share(true)},keyEvents:{keyUp:!1,keyDown:!0}},$&' },
    }, {
        find: '"push-to-talk-priority"',
        replacement: { match: /=\[(\{id:.{0,25}value:\i\.\i\.UNASSIGNED)/,
            replace: '=[{id:"relay-screen-share",value:"RELAY_SCREEN_SHARE",label:"Relay Screenshare"},$1' },
    }],
    async share(instant = false) {
        if (!active) return;
        const existing = [...connections.values()].find(connection => connection.rtc.isStreamSender());
        if (existing) { stopStream(existing.rtc.getMediaStreamKey()); return; }
        const channelId = SelectedChannelStore.getVoiceChannelId();
        if (!channelId) return;
        const channel = ChannelStore.getChannel(channelId);
        const voice = [...connections.values()].find(connection => connection.rtc.context === "default" && connection.ready);
        if (!channel || !voice) return;
        if (sharing) return;
        sharing = true;
        try {
            const saved = getShareQuality();
            const engine = MediaEngineStore.getMediaEngine() as unknown as {
                getDesktopSource(quality: { height: number; frameRate: number }, audio: boolean): Promise<string>;
            };
            let source: Promise<string>;
            // The browser engine calls getDisplayMedia synchronously, then awaits capture.
            automaticCapture = instant;
            try { source = engine.getDesktopSource({ height: saved.height, frameRate: saved.fps }, saved.audio); }
            finally { automaticCapture = false; }
            const sourceId = await source;
            if (connections.get(voice.rtc) !== voice || !voice.ready || SelectedChannelStore.getVoiceChannelId() !== channelId) { endCapture(); return; }
            const quality = getShareQuality();
            startStream(channel.guild_id ?? null, channel.id, { pid: null, sourceId, sourceName: "Relay",
                sound: quality.audio, previewDisabled: !quality.preview });
        } catch (error) {
            if (!(error instanceof Error) || !["NotAllowedError", "AbortError"].includes(error.name)) toast("Relay: " + String(error));
        } finally { sharing = false; }
    },
    toolboxActions: { "Share Screen": () => plugin.share() },
    videoCodec(rtp: { codec: string; payload: number }[], fmtp: { payload: number; config: string }[], name: string) {
        return rtp.find(codec => codec.codec === name && (name !== "H264" || fmtp.some(format =>
            format.payload === codec.payload && /(?:^|;)profile-level-id=42e0[\da-f]{2}(?:;|$)/i.test(format.config)
                && /(?:^|;)packetization-mode=1(?:;|$)/.test(format.config))))
            ?? rtp.find(codec => codec.codec === name);
    },
    videoAnswer(answer: RTCSessionDescriptionInit, offer?: RTCSessionDescriptionInit): RTCSessionDescriptionInit {
        if (answer.type !== "answer" || !answer.sdp || !offer?.sdp) return answer;
        const offered = offer.sdp.split(/(?=^m=)/m);
        const sdp = answer.sdp.split(/(?=^m=)/m).map(section => {
            if (!section.startsWith("m=video ") || /a=rtpmap:\d+ AV1\//i.test(section)) return section;
            const mid = /^a=mid:(.+)\r?$/m.exec(section)?.[1];
            const source = offered.find(part => part.startsWith("m=video ") && /^a=mid:(.+)\r?$/m.exec(part)?.[1] === mid);
            const payload = source && /^a=rtpmap:(\d+) AV1\/90000\r?$/im.exec(source)?.[1];
            if (!payload) return section;
            const repair = new RegExp(`^a=fmtp:(\\d+) apt=${payload}(?:;[^\\r\\n]*)?\\r?$`, "m").exec(source)?.[1];
            const payloads = repair ? [payload, repair] : [payload];
            const lines = source.split(/\r?\n/).filter(line => payloads.some(pt =>
                line.startsWith(`a=rtpmap:${pt} `) || line.startsWith(`a=fmtp:${pt} `) || line.startsWith(`a=rtcp-fb:${pt} `)));
            return section.replace(/^(m=video [^\r\n]+)/, `$1 ${payloads.join(" ")}`)
                .replace(/(?:\r?\n)*$/, "\r\n") + lines.join("\r\n") + "\r\n";
        }).join("");
        return { type: answer.type, sdp };
    },
    encryptionWorker(url: URL, options: WorkerOptions) {
        return new Worker(blob(`const relayWorkerURL=${JSON.stringify(url.href)};\n${videoWorkerSource}`), options);
    },
    usesNativeVoice() { return active && !!registry; },
    addStreamTrack(output: StreamOutput, track: MediaStreamTrack) {
        if (active) streamOutputs.add(output);
        output.addTrack(track);
        if (active) output.updateAudioElement();
    },
    routeStreamOutput(output: StreamOutput) {
        return streamOutputs.has(output) && playback?.routeStreamAudio(output);
    },
    removeStreamOutput(output: StreamOutput) {
        if (streamOutputs.delete(output)) playback?.removeStreamAudio(output);
    },
    voiceStatus(label: React.ReactNode, channel = SelectedChannelStore.getVoiceChannelId()) {
        const connection = connections.get(RTCConnectionStore.getRTCConnection());
        return connection?.ready && connection.rtc.channelId === channel ? "Relay Connected" : label;
    },
    captures() { return this.usesNativeVoice() && [...connections.values()].some(connection => !connection.owner && connection.ready); },
    handles(rtc: RTC) { return this.usesNativeVoice() && (rtc.context === "default" || rtc.isStreamSender()); },
    owns(rtc: RTC) { return connections.has(rtc); },
    watchStream(rtc: RTC, ssrcs: number[]) {
        if (!active || rtc.isStreamSender()) return;
        const watch = watched.get(rtc) ?? { ssrc: 0, recovering: false };
        const ssrc = ssrcs[0] ?? 0;
        watched.set(rtc, watch);
        if (!ssrc) watch.recovering = false;
        if (watch.ssrc === ssrc) return;
        clearTimeout(watch.timer);
        watch.ssrc = ssrc;
        watch.timer = ssrc ? setTimeout(() => checkStream(rtc, watch).catch(() => {}), 4000) : undefined;
    },
    connect(rtc: RTC, endpoint: string | null, token: string | null) {
        const existing = connections.get(rtc);
        const resume = existing && !existing.ended && rtc.isStreamSender() && endpoint && token && !rtc._destroyed;
        if (!resume) this.disconnect(rtc, !!existing && !rtc._destroyed);
        if (rtc._destroyed) return;
        rtc._cancelReconnect();
        rtc._cleanupSocket();
        if (rtc._nextChannelId) { rtc._channelId = rtc._nextChannelId; rtc._nextChannelId = undefined; }
        rtc.endpoint = endpoint;
        rtc.token = token;
        if (!endpoint || !token) { rtc.setState("AWAITING_ENDPOINT"); return; }
        const host = (value: string) => value.replace(/^wss?:\/\//, "").replace(/\/$/, "");
        if (resume) {
            existing.ready = false;
            rtc.setState("RTC_CONNECTING");
            send({ op: "reconnect", id: existing.id, endpoint: host(endpoint), token });
            return;
        }
        const owner = rtc.context === "stream" ? rtc.getExtraConnectionOptions().streamUserId : undefined;
        const connection: Connection = { id: crypto.randomUUID(), rtc, owner, ready: false, started: false };
        connections.set(rtc, connection);
        rtc._mediaEngineConnectionId = connection.id;
        rtc.setState("RTC_CONNECTING");
        ensurePlayback().then(current => {
            if (!active || connections.get(rtc) !== connection || playback !== current || !rtc.endpoint || !rtc.token) return;
            send({ op: "connect", id: connection.id, user: rtc.userId, session: rtc.sessionId,
                server: rtc.trueServerId, channel: rtc.trueChannelId, endpoint: host(rtc.endpoint), token: rtc.token,
                sending: rtc.isStreamSender(), ...voiceState() });
            syncVoice();
        }).catch(error => {
            if (active && connections.get(rtc) === connection) fail(error.message);
        });
    },
    // Reconnecting an ended connection keeps its capture, screens and streams.
    disconnect(rtc: RTC, reconnecting = false) {
        clearTimeout(watched.get(rtc)?.timer);
        watched.delete(rtc);
        const connection = connections.get(rtc);
        if (!connection) return;
        if (!connection.owner) removeCameras(rtc);
        if (!connection.ended) send({ op: "stop", id: connection.id });
        connections.delete(rtc);
        syncCamera();
        if (reconnecting) return;
        if (rtc.isStreamSender()) endCapture();
        if (connection.owner) removeScreen(connection.owner);
        else {
            for (const child of [...connections.values()]) this.disconnect(child.rtc);
        }
        if (!connections.size) closePlayback();
    },
    start() {
        active = true;
        const module = find(m => typeof m === "object" && Object.values(m).some(v => typeof v === "function" && v.toString().includes('"VideoStream"')));
        if (module) {
            const functions = Object.values(module).filter(v => typeof v === "function") as Function[];
            registry = {
                add: functions.find(f => f.toString().includes('"VideoStream"')) as (stream: MediaStream) => string,
                remove: functions.find(f => f.toString().includes("delete ")) as (id: string) => void,
            };
        }
        if (!registry?.add || !registry.remove) { active = false; toast("Relay: Discord's video interface changed. Native media is disabled."); return; }
        for (const store of [MediaEngineStore, VoiceStateStore, SelectedChannelStore]) store.addChangeListener(syncVoice);
        originalCapture = navigator.mediaDevices.getDisplayMedia;
        navigator.mediaDevices.getDisplayMedia = nativeCapture;
        MediaEngineStore.emitChange();
    },
    stop() {
        active = false;
        MediaEngineStore.emitChange();
        closeShareDialog();
        if ([...connections.values()].some(c => !c.owner)) ChannelActions.selectVoiceChannel(null);
        for (const store of [MediaEngineStore, VoiceStateStore, SelectedChannelStore]) store.removeChangeListener(syncVoice);
        if (navigator.mediaDevices.getDisplayMedia === nativeCapture) navigator.mediaDevices.getDisplayMedia = originalCapture;
        preparing?.reject(new Error("Relay stopped"));
        preparing = undefined;
        captureTrack?.stop();
        for (const connection of connections.values()) connection.rtc.setState("RTC_DISCONNECTED");
        connections.clear();
        closePlayback();
        streamOutputs.clear();
        for (const watch of watched.values()) clearTimeout(watch.timer);
        watched.clear();
    },
});

export default plugin;
