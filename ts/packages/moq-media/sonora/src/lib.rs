//! The C ABI @caprid/moq-media's sonora engine calls: WebRTC's AEC3, high-pass filter, and optionally its noise
//! suppressor and AGC2, as ported to Rust by sonora, on 10 ms mono frames. Each engine owns its frame buffers; the
//! caller writes the capture (microphone) and render (far-end) frames into them, calls `sonora_process`, and reads
//! the output frame.

use sonora::config::{AdaptiveDigital, EchoCanceller, GainController2, HighPassFilter, NoiseSuppression};
use sonora::{AudioProcessing, Config, StreamConfig};

/// `flags` bit: run WebRTC's noise suppressor after the echo canceller.
pub const NOISE_SUPPRESSION: u32 = 1;
/// `flags` bit: run AGC2's adaptive digital gain and limiter.
pub const GAIN_CONTROL: u32 = 2;

pub struct Engine {
    apm: AudioProcessing,
    capture: Vec<f32>,
    render: Vec<f32>,
    output: Vec<f32>,
    render_output: Vec<f32>,
}

/// Create an engine at `rate` Hz (8, 16, 32 or 48 kHz); null for another rate. Frames are `rate / 100` samples.
#[unsafe(no_mangle)]
pub extern "C" fn sonora_create(rate: u32, flags: u32) -> *mut Engine {
    if ![8_000, 16_000, 32_000, 48_000].contains(&rate) {
        return std::ptr::null_mut();
    }
    let config = Config {
        echo_canceller: Some(EchoCanceller::default()),
        high_pass_filter: Some(HighPassFilter::default()),
        noise_suppression: (flags & NOISE_SUPPRESSION != 0).then(NoiseSuppression::default),
        gain_controller2: (flags & GAIN_CONTROL != 0).then(|| GainController2 {
            adaptive_digital: Some(AdaptiveDigital::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let stream = StreamConfig::new(rate, 1);
    let apm = AudioProcessing::builder().config(config).capture_config(stream).render_config(stream).build();
    let frame = (rate / 100) as usize;
    Box::into_raw(Box::new(Engine {
        apm,
        capture: vec![0.0; frame],
        render: vec![0.0; frame],
        output: vec![0.0; frame],
        render_output: vec![0.0; frame],
    }))
}

/// Where to write the next capture frame.
#[unsafe(no_mangle)]
pub extern "C" fn sonora_capture(engine: *mut Engine) -> *mut f32 {
    unsafe { (*engine).capture.as_mut_ptr() }
}

/// Where to write the next render frame.
#[unsafe(no_mangle)]
pub extern "C" fn sonora_render(engine: *mut Engine) -> *mut f32 {
    unsafe { (*engine).render.as_mut_ptr() }
}

/// Where `sonora_process` writes the processed capture frame.
#[unsafe(no_mangle)]
pub extern "C" fn sonora_output(engine: *mut Engine) -> *const f32 {
    unsafe { (*engine).output.as_ptr() }
}

/// Process one frame: the render frame first when `has_render` is not 0, then the capture frame into the output.
/// Returns 0, or a negative number when sonora refused a frame.
#[unsafe(no_mangle)]
pub extern "C" fn sonora_process(engine: *mut Engine, has_render: u32) -> i32 {
    let engine = unsafe { &mut *engine };
    if has_render != 0 {
        let source: [&[f32]; 1] = [&engine.render];
        let mut destination: [&mut [f32]; 1] = [&mut engine.render_output];
        if engine.apm.process_render_f32(&source, &mut destination).is_err() {
            return -1;
        }
    }
    let source: [&[f32]; 1] = [&engine.capture];
    let mut destination: [&mut [f32]; 1] = [&mut engine.output];
    if engine.apm.process_capture_f32(&source, &mut destination).is_err() {
        return -2;
    }
    0
}

/// Free an engine.
#[unsafe(no_mangle)]
pub extern "C" fn sonora_destroy(engine: *mut Engine) {
    if !engine.is_null() {
        drop(unsafe { Box::from_raw(engine) });
    }
}
