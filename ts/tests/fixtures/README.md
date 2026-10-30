# Media fixtures

`mediabunny-avc.mp4` is an original FFmpeg-generated test pattern: four 32×32 frames, AVC High
profile, 10 fps, keyframes at frames 0 and 2, no B-frames or audio. It exercises Mediabunny's real
MP4 demuxer and encoder-provided avcC, without requiring WebCodecs, FFmpeg, or a relay at test time.

Regenerate from the repository root with FFmpeg and libx264 installed:

```sh
ffmpeg -hide_banner -loglevel error -f lavfi -i 'testsrc2=size=32x32:rate=10' \
  -frames:v 4 -c:v libx264 -profile:v high -pix_fmt yuv420p -g 2 -bf 0 \
  -fflags +bitexact -flags:v +bitexact -map_metadata -1 -movflags +faststart \
  ts/tests/fixtures/mediabunny-avc.mp4
```

`mediabunny-avc-bframes.mp4` uses eight frames with one B-frame between reference frames and a
keyframe every three frames. It tests decode-order pacing, preserved presentation timestamps,
and skipping a keyframe while relay demand is absent:

```sh
ffmpeg -hide_banner -loglevel error -f lavfi -i 'testsrc2=size=32x32:rate=10' \
  -frames:v 8 -c:v libx264 -profile:v high -pix_fmt yuv420p -g 3 -bf 1 \
  -x264-params b-adapt=0:scenecut=0 -fflags +bitexact -flags:v +bitexact \
  -map_metadata -1 -movflags +faststart ts/tests/fixtures/mediabunny-avc-bframes.mp4
```

## `vod-folder/`

Four tiny original MP4s for the `vod-folder` example's tests (`tests/vod-folder.test.js`). Each is a 64×64
FFmpeg test pattern, AVC High, 10 fps, 3 seconds (30 frames), two B-frames between reference frames and a
keyframe every 10 frames (three one-second groups), plus a 440 Hz sine tone. They differ in where the header
sits and in the audio codec:

- `header-start.mp4`: `moov` before `mdat` (faststart), Opus audio.
- `header-end.mp4`: `moov` after `mdat`, AAC audio.
- `frag-mfra.mp4`: fragmented MP4 (one `moof` per keyframe) with a trailing `mfra` index, AAC audio.
- `frag-nomfra.mp4`: fragmented MP4 without the `mfra`, so a reader must walk every `moof`, AAC audio.

Regenerate from the repository root with FFmpeg, libx264, libopus and the native AAC encoder installed:

```sh
mkdir -p ts/tests/fixtures/vod-folder
IN="-f lavfi -i testsrc2=size=64x64:rate=10 -f lavfi -i sine=frequency=440:sample_rate=48000 -t 3 -map 0:v -map 1:a"
V="-c:v libx264 -profile:v high -pix_fmt yuv420p -b:v 40k -maxrate 40k -bufsize 80k \
  -x264-params bframes=2:keyint=10:min-keyint=10:scenecut=0:b-adapt=0 \
  -fflags +bitexact -flags:v +bitexact -map_metadata -1"
OUT=ts/tests/fixtures/vod-folder
ffmpeg -hide_banner -loglevel error -y $IN $V -c:a libopus -b:a 16k -movflags +faststart $OUT/header-start.mp4
ffmpeg -hide_banner -loglevel error -y $IN $V -c:a aac -b:a 32k $OUT/header-end.mp4
ffmpeg -hide_banner -loglevel error -y $IN $V -c:a aac -b:a 32k \
  -movflags +frag_keyframe+empty_moov+default_base_moof $OUT/frag-mfra.mp4
ffmpeg -hide_banner -loglevel error -y $IN $V -c:a aac -b:a 32k \
  -movflags +frag_keyframe+empty_moov+default_base_moof+skip_trailer $OUT/frag-nomfra.mp4
```
