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

`vod-folder/ac3-audio.mp4` is the same video with AC-3 mono audio, a codec the mappers do not map, so the mapper
leaves its audio out and says why:

```sh
ffmpeg -hide_banner -loglevel error -y $IN $V -flags:a +bitexact -c:a ac3 -b:a 32k -ac 1 -movflags +faststart \
  $OUT/ac3-audio.mp4
```

### `vod-folder/orientation/`

One stream, seven files, for the mapper's video orientation (`rotation` and `flip` in the catalog): `upright.mp4` is a
64×36 FFmpeg test pattern, AVC High, 10 fps, 2 seconds (20 frames), two B-frames between reference frames and a keyframe
every 10 frames, video only. The others are the same stream copied with a display matrix in the track header. Their
names give the catalog's clockwise rotation; FFmpeg's `-display_rotation` counts counterclockwise, hence the signs.

- `rotate-90.mp4` (`rotation: 90`, as an iPhone portrait clip), `rotate-180.mp4`, `rotate-270.mp4`.
- `mirror.mp4` (`flip: true`) and `mirror-rotate-90.mp4` (`rotation: 90, flip: true`).
- `rotate-45.mp4`: a 45° turn, which the mapper refuses.

Regenerate from the repository root with FFmpeg 7 or later (for `-display_rotation`) and libx264 installed:

```sh
OUT=ts/tests/fixtures/vod-folder/orientation
mkdir -p $OUT
ffmpeg -hide_banner -loglevel error -y -f lavfi -i testsrc2=size=64x36:rate=10 -t 2 \
  -c:v libx264 -profile:v high -pix_fmt yuv420p -b:v 40k \
  -x264-params bframes=2:keyint=10:min-keyint=10:scenecut=0:b-adapt=0 \
  -fflags +bitexact -flags:v +bitexact -map_metadata -1 -movflags +faststart $OUT/upright.mp4
turn() { out=$1; shift; ffmpeg -hide_banner -loglevel error -y "$@" -i $OUT/upright.mp4 -c copy \
  -fflags +bitexact -map_metadata -1 -movflags +faststart $OUT/$out; }
turn rotate-90.mp4 -display_rotation -90
turn rotate-180.mp4 -display_rotation 180
turn rotate-270.mp4 -display_rotation 90
turn mirror.mp4 -display_hflip
turn mirror-rotate-90.mp4 -display_rotation -90 -display_hflip
turn rotate-45.mp4 -display_rotation -45
```

## `hevc/`

Four tiny original HEVC MP4s for the HEVC and AAC mappers (`tests/hevc-aac.test.ts`) and the `vod-folder` example
(`tests/vod-folder.test.js`). Each is a 64×64 FFmpeg test pattern encoded with libx265, 10 fps, 3 seconds (30 frames),
two B-frames between reference frames and a keyframe every 10 frames (three one-second groups), plus a 440 Hz tone as
AAC-LC stereo at 48 kHz (AudioSpecificConfig `119056e500`):

- `main-hvc1.mp4`: HEVC Main, 8-bit 4:2:0, `hvc1` sample entry (parameter sets in the `hvcC` only), `moov` first.
  Codec string `hvc1.1.6.L30.90`.
- `main10-hlg-hev1.mp4`: HEVC Main 10, 10-bit, BT.2020 primaries and matrix with the HLG transfer (a `colr` box and
  the SPS VUI), `hev1` sample entry with the parameter sets repeated in every keyframe (`repeat-headers`), `moov`
  first. Codec string `hev1.2.4.L30.90`.
- `main10-hlg-hvc1.mp4`: the same picture as `hvc1`, `moov` after `mdat`. Codec string `hvc1.2.4.L30.90`.
- `main10-hlg-dv84.mp4`: `main10-hlg-hvc1.mp4` with a Dolby Vision configuration box (`dvvC`: profile 8, level 1,
  base layer compatibility 4, that is HLG) added to its `hvc1` sample entry by [`hevc/add-dvvc.mjs`](hevc/add-dvvc.mjs),
  the layout an iPhone writes for HDR video. The samples carry no Dolby Vision RPU NAL units: only the box is tested.

x265 writes no version SEI (`info=0`) and runs single-threaded, so the output is byte-for-byte reproducible with the
same libx265 build (4.1 here). Regenerate from the repository root with FFmpeg, libx265 and the native AAC encoder:

```sh
OUT=ts/tests/fixtures/hevc
IN="-f lavfi -i testsrc2=size=64x64:rate=10 -f lavfi -i sine=frequency=440:sample_rate=48000 -t 3 -map 0:v -map 1:a"
X="bframes=2:keyint=10:min-keyint=10:scenecut=0:b-adapt=0:info=0:pools=none:frame-threads=1:log-level=error"
HLG="setparams=color_primaries=bt2020:color_trc=arib-std-b67:colorspace=bt2020nc,format=yuv420p10le"
COMMON="-fflags +bitexact -flags:v +bitexact -flags:a +bitexact -map_metadata -1 -c:a aac -b:a 32k -ac 2"
ffmpeg -hide_banner -loglevel error -y $IN -pix_fmt yuv420p -c:v libx265 -tag:v hvc1 -x265-params $X $COMMON \
  -movflags +faststart $OUT/main-hvc1.mp4
ffmpeg -hide_banner -loglevel error -y $IN -vf $HLG -c:v libx265 -tag:v hev1 -x265-params $X:repeat-headers=1 \
  $COMMON -movflags +faststart $OUT/main10-hlg-hev1.mp4
ffmpeg -hide_banner -loglevel error -y $IN -vf $HLG -c:v libx265 -tag:v hvc1 -x265-params $X $COMMON \
  $OUT/main10-hlg-hvc1.mp4
node $OUT/add-dvvc.mjs $OUT/main10-hlg-hvc1.mp4 $OUT/main10-hlg-dv84.mp4
```
