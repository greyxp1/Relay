// Receive media independently of rendering and layout on the UI thread.
const bridge = globalThis as unknown as Worker
let socket: WebSocket
let cameraBitrate = 0
let camera: { id: string; reader: ReadableStreamDefaultReader<VideoFrame>; encoder: VideoEncoder; frameRate: number; keyframe: boolean; waiting: boolean; config?: VideoEncoderConfig } | undefined
function stopCamera() {
  if (!camera) return
  const { reader, encoder } = camera
  camera = undefined
  void reader.cancel().catch(() => {})
  if (encoder.state !== 'closed') encoder.close()
}
function cameraFailed(error: unknown) {
  stopCamera()
  bridge.postMessage(JSON.stringify({ op: 'cameraError', error: String(error) }))
}
// Encodes Discord's camera track and sends each access unit after its header.
async function startCamera(id: string, readable: ReadableStream<VideoFrame>, frameRate: number) {
  stopCamera()
  const current: NonNullable<typeof camera> = {
    id, reader: readable.getReader(), frameRate, keyframe: true, waiting: true,
    encoder: new VideoEncoder({
      output: chunk => {
        if (camera !== current || socket?.readyState !== WebSocket.OPEN) return
        // A lost frame breaks later deltas, so resume from a keyframe.
        if (socket.bufferedAmount > 1 << 20) current.waiting = current.keyframe = true
        if (current.waiting && chunk.type !== 'key') return
        current.waiting = false
        const data = new Uint8Array(chunk.byteLength)
        chunk.copyTo(data)
        socket.send(JSON.stringify({ op: 'cameraFrame', id, keyframe: chunk.type === 'key', timestamp: Math.max(0, Math.round(chunk.timestamp)) }))
        socket.send(data)
      },
      error: error => { if (camera === current) cameraFailed(error) },
    }),
  }
  camera = current
  try {
    for (;;) {
      const { value: frame, done } = await current.reader.read()
      if (done || camera !== current) { frame?.close(); return }
      const { displayWidth: width, displayHeight: height } = frame
      if (!cameraBitrate || current.encoder.encodeQueueSize > 1) { frame.close(); continue }
      const config = current.config
      if (config?.width !== width || config.height !== height || config.bitrate !== cameraBitrate) {
        const pixels = width * height
        // Constrained baseline, at the lowest level that fits the frame size.
        const level = pixels <= 921600 ? '1f' : pixels <= 2097152 ? '28' : '33'
        current.config = { codec: `avc1.42e0${level}`, width, height, bitrate: cameraBitrate, framerate: current.frameRate,
          latencyMode: 'realtime', avc: { format: 'annexb' } }
        current.encoder.configure(current.config)
        if (config?.width !== width || config.height !== height) current.keyframe = true
      }
      current.encoder.encode(frame, { keyFrame: current.keyframe })
      current.keyframe = false
      frame.close()
    }
  } catch (error) {
    if (camera === current) cameraFailed(error)
  }
}
bridge.onmessage = ({ data }) => {
  if (data instanceof MessagePort) {
    data.onmessage = ({ data: samples }: MessageEvent<ArrayBuffer>) => {
      if (socket?.readyState === WebSocket.OPEN && socket.bufferedAmount < samples.byteLength * 3) {
        socket.send(samples)
      }
    }
    return
  }
  if (typeof data === 'string') {
    if (socket?.readyState === WebSocket.OPEN) socket.send(data)
    return
  }
  if ('camera' in data) {
    if (data.camera) void startCamera(data.id, data.camera, data.frameRate)
    else stopCamera()
    return
  }
  if ('cameraBitrate' in data) { cameraBitrate = data.cameraBitrate; return }
  if ('cameraKeyframe' in data) { if (camera) camera.keyframe = true; return }
  socket = new WebSocket(data.url)
  socket.binaryType = 'arraybuffer'
  socket.onmessage = ({ data }) => {
    if (data instanceof ArrayBuffer) bridge.postMessage(data, [data])
    else bridge.postMessage(data)
  }
  socket.onerror = socket.onclose = () => bridge.postMessage({ closed: true })
}
export {}
