/**
 * Video capture from a `MediaStreamTrack` at a fixed coded size: the track plays in a detached, muted `<video>`, and
 * each frame is drawn into a canvas of the configured size, so a track of another size or shape (a switched camera)
 * keeps the encoder and its decoder configuration. It needs no `MediaStreamTrackProcessor`, so it works in every
 * engine. The picture keeps its aspect ratio, centred on black.
 */

/** A source of frames at one coded size. */
export interface VideoCapture {
  /** Capture another track, or none. */
  useTrack(track: MediaStreamTrack | undefined): void;
  /**
   * The current picture as a frame of the configured size, stamped `timestampUs`, or `undefined` while the track has
   * no picture yet. The caller closes it.
   */
  grab(timestampUs: number): VideoFrame | undefined;
  close(): void;
}

export function createVideoCapture(width: number, height: number): VideoCapture {
  const video = document.createElement('video');
  video.muted = true;
  video.playsInline = true;
  video.autoplay = true;
  const canvas = new OffscreenCanvas(width, height);
  const context = canvas.getContext('2d', { alpha: false }) as OffscreenCanvasRenderingContext2D;
  context.fillStyle = 'black';
  return {
    useTrack(track) {
      video.srcObject = track ? new MediaStream([track]) : null;
      if (track) video.play().catch(() => {});
    },
    grab(timestampUs) {
      const { videoWidth, videoHeight } = video;
      if (!video.srcObject || video.readyState < HTMLMediaElement.HAVE_CURRENT_DATA || !videoWidth || !videoHeight) {
        return undefined;
      }
      const scale = Math.min(width / videoWidth, height / videoHeight);
      const drawWidth = Math.round(videoWidth * scale);
      const drawHeight = Math.round(videoHeight * scale);
      if (drawWidth !== width || drawHeight !== height) context.fillRect(0, 0, width, height);
      context.drawImage(video, (width - drawWidth) / 2, (height - drawHeight) / 2, drawWidth, drawHeight);
      return new VideoFrame(canvas, { timestamp: timestampUs });
    },
    close() {
      video.pause();
      video.srcObject = null;
    },
  };
}
