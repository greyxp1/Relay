// Capture uses 8-bit NV12. Read its sequence header so WebCodecs gets the negotiated profile and level.
function streamVideoCodec(data: Uint8Array, kind: number) {
  if (kind === 2) {
    for (let offset = 0; offset < data.length;) {
      const header = data[offset++], type = (header >> 3) & 15
      if (header & 4) offset++
      let size = data.length - offset
      if (header & 2) {
        size = 0
        let shift = 0, byte
        do {
          if (offset >= data.length || shift > 49) throw new Error('Invalid AV1 OBU size.')
          byte = data[offset++]
          size += (byte & 127) * 2 ** shift
          shift += 7
        } while (byte & 128)
      }
      const end = offset + size
      if (end > data.length) throw new Error('Truncated AV1 OBU.')
      if (type === 1) {
        let bit = offset * 8
        const read = count => {
          if (bit + count > end * 8) throw new Error('Truncated AV1 sequence header.')
          let value = 0
          while (count--) { value = value * 2 + ((data[bit >> 3] >> (7 - (bit & 7))) & 1); bit++ }
          return value
        }
        const profile = read(3)
        read(1)
        const reduced = read(1)
        if (!reduced) {
          if (read(1)) {
            read(32); read(32)
            if (read(1)) {
              let zeros = 0
              while (!read(1)) if (++zeros > 32) throw new Error('Invalid AV1 timing information.')
              read(zeros)
            }
            if (read(1)) { read(5); read(32); read(5); read(5) }
          }
          read(1); read(5); read(12)
        }
        const level = read(5), tier = !reduced && level > 7 && read(1) ? 'H' : 'M'
        return `av01.${profile}.${String(level).padStart(2, '0')}${tier}.08`
      }
      offset = end
    }
  } else {
    for (let i = 0; i + 7 < data.length; i++) {
      if (data[i] || data[i + 1] || data[i + 2] !== 1) continue
      if (kind === 0 && (data[i + 3] & 31) === 7)
        return 'avc1.' + [...data.subarray(i + 4, i + 7)].map(byte => byte.toString(16).padStart(2, '0')).join('')
      if (kind === 1 && ((data[i + 3] >> 1) & 63) === 33) {
        const header = []
        for (let j = i + 5; j < data.length && header.length < 13; j++) {
          if (data[j] === 3 && data[j - 1] === 0 && data[j - 2] === 0) continue
          header.push(data[j])
        }
        if (header.length < 13) break
        let flags = 0, compatibility = 0
        for (const byte of header.slice(2, 6)) flags = (flags << 8) | byte
        for (let bit = 0; bit < 32; bit++) { compatibility = (compatibility << 1) | (flags & 1); flags >>>= 1 }
        const constraints = header.slice(6, 12)
        while (constraints.length && !constraints.at(-1)) constraints.pop()
        const space = ['', 'A', 'B', 'C'][header[1] >> 6]
        return `hev1.${space}${header[1] & 31}.${(compatibility >>> 0).toString(16)}.${header[1] & 32 ? 'H' : 'L'}${header[12]}` +
          constraints.map(byte => '.' + byte.toString(16)).join('')
      }
    }
  }
  throw new Error('The received keyframe has no video configuration.')
}

// Encoded preview and remote camera frames arrive from the local companion.
interface PlaybackDecoder {
  last: number
  decoder: VideoDecoder
}
interface PlaybackScreen {
  stream: MediaStream
  writer: WritableStreamDefaultWriter<VideoFrame>
  started: boolean
  recovering?: boolean
  decoding?: PlaybackDecoder
}
interface PlaybackConnection {
  url: string
  worker: string
  streamAudio: () => string
  audioError: (error: unknown) => void
  control: (message: any) => void
  frame: (owner: string, stream: MediaStream) => void
}
export interface StreamOutput {
  audioElement: HTMLAudioElement | null
  stream: MediaStream
  _mute: boolean
  _volume: number
  addTrack(track: MediaStreamTrack): number
  updateAudioElement(): void
}
interface StreamInput {
  track: MediaStreamTrack
  source: MediaStreamAudioSourceNode
  gain: GainNode
  ready: boolean
}
declare const MediaStreamTrackGenerator: {
  new (options: { kind: 'video' }): MediaStreamTrack & { writable: WritableStream<VideoFrame> }
}
export class BrowserPlayback {
  screens = new Map<string, PlaybackScreen>()
  private decoderCount = 0
  failed = new Set<string>()
  closed = false
  socket: Worker
  disconnected?: () => void
  private audio?: { context: AudioContext; mixer: Promise<AudioWorkletNode> }
  private streamInputs = new Map<StreamOutput, StreamInput>()
  private streamAudioFailure?: Error
  private streamIsolationRequired = false
  constructor(public report: (message: string, owner?: string, recover?: boolean) => void, public connection: PlaybackConnection) {}
  async start() {
    if (this.closed) return
    const socket = this.socket = new Worker(this.connection.worker, { type: 'module' })
    const connected = new Promise<void>((resolve, reject) => {
      let ready = false
      socket.onmessage = ({ data }) => {
        if (data.closed) { disconnected(); return }
        if (typeof data !== 'string') return this.packet(new Uint8Array(data))
        const reply = JSON.parse(data)
        if (reply.op) { this.connection.control(reply); return }
        if (!ready) {
          if (reply.error) reject(new Error(reply.error))
          else { ready = true; resolve() }
        } else if (reply.error) this.fail(new Error(reply.error))
      }
      const disconnected = () => {
        const error = new Error('The local media connection closed.')
        if (!ready) reject(error)
        else if (!this.closed) this.fail(error)
      }
      this.disconnected = disconnected
      socket.onerror = disconnected
    })
    socket.postMessage({ url: this.connection.url })
    await connected
  }
  routeStreamAudio(output: StreamOutput) {
    const element = output.audioElement
    if (this.closed || !element) return false
    const track = output.stream.getAudioTracks()[0]
    let input = this.streamInputs.get(output)
    if (input?.track !== track) {
      this.removeStreamAudio(output)
      input = undefined
      if (track && !this.streamAudioFailure) {
        try {
          const { context, mixer } = this.audio ??= this.startStreamAudio()
          const source = context.createMediaStreamSource(new MediaStream([track]))
          const gain = context.createGain()
          const next = { track, source, gain, ready: false }
          gain.gain.value = 0
          this.streamInputs.set(output, next)
          source.connect(gain)
          Promise.all([mixer, context.resume()]).then(([node]) => {
            if (this.streamInputs.get(output) !== next) return
            gain.connect(node)
            next.ready = true
            output.updateAudioElement()
          }).catch(error => {
            if (this.streamInputs.get(output) === next) this.failStreamAudio(error)
          })
          input = next
        } catch (error) {
          this.failStreamAudio(error)
        }
      }
    }
    if (!input?.ready && !this.streamIsolationRequired) return false
    element.muted = true
    if (input?.ready) input.gain.gain.value = output._mute ? 0 : output._volume / 100
    return true
  }
  requireStreamIsolation() {
    if (this.streamAudioFailure) throw this.streamAudioFailure
    // Keep the browser output off until the media connection closes, including while a share stops.
    this.streamIsolationRequired = true
    for (const output of this.streamInputs.keys()) output.updateAudioElement()
  }
  private failStreamAudio(error: unknown) {
    if (this.closed || this.streamAudioFailure) return
    this.streamAudioFailure = new Error('Could not isolate received stream audio', { cause: error })
    for (const output of this.streamInputs.keys()) {
      this.removeStreamAudio(output)
      output.updateAudioElement()
    }
    void this.audio?.context.close().catch(() => {})
    this.audio = undefined
    this.connection.audioError(error)
  }
  private startStreamAudio() {
    // The worklet passes Discord's mix to the companion without opening a browser output.
    const options = { sampleRate: 48000, sinkId: { type: 'none' } }
    const context = new AudioContext(options)
    const mixer = Promise.resolve().then(() => context.audioWorklet.addModule(this.connection.streamAudio())).then(() => {
      if (this.closed) throw new Error('The local media connection closed.')
      const node = new AudioWorkletNode(context, 'relay-stream-audio', {
        numberOfOutputs: 0, channelCountMode: 'explicit',
      })
      node.onprocessorerror = () => this.failStreamAudio(new Error('The stream audio processor stopped.'))
      const { port1, port2 } = new MessageChannel()
      this.socket.postMessage(port1, [port1])
      node.port.postMessage(port2, [port2])
      return node
    })
    void mixer.catch(error => this.failStreamAudio(error))
    return { context, mixer }
  }
  removeStreamAudio(output: StreamOutput) {
    const input = this.streamInputs.get(output)
    if (!input) return
    this.streamInputs.delete(output)
    input.source.disconnect()
    input.gain.disconnect()
    if (!this.closed && !this.streamInputs.size) void this.audio?.context.suspend().catch(() => {})
  }
  packet(bytes: Uint8Array) {
    if (this.closed) return
    if (bytes.length < 18) return this.fail(new Error('Invalid local media frame.'))
    const owner = bytes[0] === 2 ? new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getBigUint64(2).toString() : undefined
    if (bytes.length > 1048594) return this.fail(new Error('Invalid local media frame.'), owner)
    if (owner && this.failed.has(owner)) return
    if (owner && this.screens.get(owner)?.recovering) {
      if (!(bytes[1] & 1)) return
      this.reset(owner)
    }
    try {
      this.decodePacket(bytes)
    } catch (error) {
      this.fail(error, owner)
    }
  }
  decodePacket(bytes: Uint8Array) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    const user = view.getBigUint64(2).toString()
    if (bytes[0] === 4) { this.reset(user); return }
    if (bytes[0] !== 2) throw new Error('Invalid local media frame type.')
    const time = Number(view.getBigUint64(10)) / 4294967296
    const screen = this.screen(user)
    let entry = screen.decoding
    if (!entry) {
      if (!(bytes[1] & 1)) return
      if (this.decoderCount >= 128) throw new Error('Too many video streams.')
      if (!globalThis.VideoDecoder) throw new Error('This browser needs WebCodecs video decoding support to show the preview.')
      const codec = streamVideoCodec(bytes.subarray(18), bytes[1] >> 1)
      const active = () => !this.closed && screen.decoding === entry
      const decoder = new VideoDecoder({
        output: frame => {
          if (!active() || screen.writer.desiredSize <= 0) { frame.close(); return }
          screen.writer.write(frame).then(() => {
            if (active() && !screen.started) {
              screen.started = true
              this.connection.frame(user, screen.stream)
            }
          }).catch(error => { if (active()) this.fail(error, user) }).finally(() => frame.close())
        },
        error: error => {
          if (!active()) return
          // Chromium decodes H.265 only through platform decoders, which Linux often lacks, so the preview is skipped quietly.
          // Viewers still receive it. Chromium reports unsupported configurations as OperationError, which also covers other failures.
          void VideoDecoder.isConfigSupported({ codec }).catch(() => ({ supported: true })).then(({ supported }) => {
            if (!active()) return
            if (supported) return this.fail(error, user)
            this.reset(user)
            this.failed.add(user)
          })
        },
      })
      entry = { last: -1, decoder }
      screen.decoding = entry
      this.decoderCount++
      // Allow decoder buffering so software AV1 previews can keep up with high-FPS capture.
      decoder.configure({ codec })
    }
    if (time <= entry.last || entry.decoder.state === 'closed') return
    if (entry.decoder.decodeQueueSize >= 32) {
      this.reset(user)
      screen.recovering = true
      this.report('', user, true)
      return
    }
    entry.last = time
    entry.decoder.decode(new EncodedVideoChunk({
      type: bytes[1] & 1 ? 'key' : 'delta', timestamp: Math.round(time * 1e6), data: bytes.subarray(18),
    }))
  }
  screen(owner: string) {
    if (this.closed) throw new Error('The local media connection closed.')
    let screen = this.screens.get(owner)
    if (!screen) {
      let stream: MediaStream, writable: WritableStream<VideoFrame>
      if (globalThis.MediaStreamTrackGenerator) {
        const track = new MediaStreamTrackGenerator({ kind: 'video' })
        stream = new MediaStream([track])
        writable = track.writable
      } else {
        const canvas = document.createElement('canvas')
        stream = canvas.captureStream(0)
        const track = stream.getVideoTracks()[0] as CanvasCaptureMediaStreamTrack
        writable = new WritableStream({ write(frame: VideoFrame) {
          if (canvas.width !== frame.displayWidth) canvas.width = frame.displayWidth
          if (canvas.height !== frame.displayHeight) canvas.height = frame.displayHeight
          canvas.getContext('2d', { alpha: false }).drawImage(frame, 0, 0)
          track.requestFrame()
        } })
      }
      screen = { stream, writer: writable.getWriter(), started: false }
      this.screens.set(owner, screen)
    }
    return screen
  }
  reset(owner: string) {
    this.failed.delete(owner)
    const screen = this.screens.get(owner)
    if (!screen) return
    if (screen.decoding) {
      if (screen.decoding.decoder.state !== 'closed') screen.decoding.decoder.close()
      screen.decoding = undefined
      this.decoderCount--
    }
    screen.recovering = false
  }
  removeScreen(owner: string) {
    this.reset(owner)
    const screen = this.screens.get(owner)
    screen?.stream.getTracks().forEach(track => track.stop())
    screen?.writer.abort().catch(() => {})
    this.screens.delete(owner)
  }
  fail(error: Error, owner?: string) {
    if (this.closed || (owner && this.failed.has(owner))) return
    if (owner) {
      this.reset(owner)
      this.failed.add(owner)
    } else this.close()
    this.report(error.message || String(error), owner)
  }
  close() {
    if (this.closed) return
    this.closed = true
    for (const output of this.streamInputs.keys()) this.removeStreamAudio(output)
    void this.audio?.context.close().catch(() => {})
    this.socket?.terminate()
    this.disconnected?.()
    for (const owner of this.screens.keys()) this.removeScreen(owner)
    this.failed.clear()
  }
}
