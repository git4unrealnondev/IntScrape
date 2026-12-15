//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;
use std::io::Cursor;
use std::time::Instant;

/// Isolates which libwebp knob makes a single 250x250 frame expensive.
///
/// The plugin's `EncodingConfig` reaches libwebp through `webp_animation`,
/// whose `apply_to` copies `pass` but never `method` or `thread_level`. So
/// what actually runs is lossy / quality 50 / **method 4 (the
/// `WebPConfigInit` default)** / **pass 10** / **thread_level 0
/// (single-threaded)** — the plugin's `method: 6` is dead config.
///
/// Each knob is measured against that baseline, and `thread_level` also
/// compares output bytes, since that is the only candidate that could be free.
#[test]
#[ignore = "manual benchmark: which webp knob dominates a 250x250 frame"]
fn webp_knob_bench() {
    const W: u32 = 250;
    const H: u32 = 250;
    const RUNS: usize = 5;

    // Deterministic pseudo-noise, standing in for a decoded video frame.
    let mut pixels = vec![0u8; (W * H * 4) as usize];
    let mut state: u32 = 0x1234_5678;
    for byte in pixels.iter_mut() {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        *byte = (state >> 16) as u8;
    }

    // Mirrors LossyEncodingConfig::apply_to for the plugin's values.
    let base = |cfg: &mut webp::WebPConfig| {
        cfg.lossless = 0;
        cfg.quality = 50.0;
        cfg.segments = 1;
        cfg.sns_strength = 70;
        cfg.filter_strength = 100;
        cfg.filter_sharpness = 0;
        cfg.filter_type = 1;
        cfg.preprocessing = 1;
        cfg.pass = 10;
        cfg.alpha_compression = 1;
        cfg.alpha_filtering = 2;
        cfg.alpha_quality = 50;
    };

    type WebpVariant = (&'static str, Box<dyn Fn(&mut webp::WebPConfig)>);
    let variants: Vec<WebpVariant> = vec![
        ("baseline (pass=10, thread=0)", Box::new(|_| {})),
        (
            "thread_level=1",
            Box::new(|c: &mut webp::WebPConfig| c.thread_level = 1),
        ),
        (
            "thread_level=2",
            Box::new(|c: &mut webp::WebPConfig| c.thread_level = 2),
        ),
        ("pass=1", Box::new(|c: &mut webp::WebPConfig| c.pass = 1)),
        (
            "method=6",
            Box::new(|c: &mut webp::WebPConfig| c.method = 6),
        ),
        (
            "method=4 (already the default)",
            Box::new(|c: &mut webp::WebPConfig| c.method = 4),
        ),
        (
            "sns_strength=0",
            Box::new(|c: &mut webp::WebPConfig| c.sns_strength = 0),
        ),
        (
            "filter_strength=0",
            Box::new(|c: &mut webp::WebPConfig| c.filter_strength = 0),
        ),
        (
            "preprocessing=0",
            Box::new(|c: &mut webp::WebPConfig| c.preprocessing = 0),
        ),
        (
            "thread=1 + pass=1",
            Box::new(|c: &mut webp::WebPConfig| {
                c.thread_level = 1;
                c.pass = 1;
            }),
        ),
    ];

    let image = webp::Encoder::from_rgba(&pixels, W, H);
    println!("\nBENCH webp knobs, one {W}x{H} frame, lossy quality 50 (x{RUNS} runs)");

    let mut baseline: Option<(f64, Vec<u8>)> = None;
    for (label, tweak) in &variants {
        let mut cfg = webp::WebPConfig::new().unwrap();
        base(&mut cfg);
        tweak(&mut cfg);

        let t = Instant::now();
        let mut out = Vec::new();
        let mut failure = None;
        for _ in 0..RUNS {
            match image.encode_advanced(&cfg) {
                Ok(memory) => out = memory.to_vec(),
                Err(error) => {
                    failure = Some(format!("{error:?}"));
                    break;
                }
            }
        }
        if let Some(error) = failure {
            println!("  {label:<32} rejected by libwebp: {error}");
            continue;
        }
        let ms = t.elapsed().as_secs_f64() * 1_000.0 / RUNS as f64;

        let note = match &baseline {
            None => {
                baseline = Some((ms, out.clone()));
                String::from("(baseline)")
            }
            Some((bms, bbytes)) => {
                let same = if bbytes == &out {
                    "identical bytes"
                } else {
                    "DIFFERENT bytes"
                };
                format!("{:>6.2}x  {same}", ms / bms)
            }
        };
        println!("  {label:<32} {ms:>8.1} ms  {note}  ({} bytes)", out.len());
    }
}

/// Splits the video thumbnail pipeline into extraction and encoding, to see
/// which half actually costs.
///
/// This is the diagnostic for "is the webp encoding pretty quick?": if the
/// encode is a small share then frame extraction is the thing to optimize,
/// and vice versa. Uses exactly the sizes and config the plugin uses
/// (50 frames, 250x250, the same EncodingConfig).
#[test]
#[ignore = "manual benchmark: video thumbnail extraction vs encoding split"]
fn video_pipeline_split_bench() {
    let bytes = include_bytes!("../../tests/assets/test.mp4");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("video.mp4");
    std::fs::write(&path, bytes).unwrap();

    const W: u32 = 250;
    const H: u32 = 250;
    const TOTAL: u64 = 50;
    const STEP: u64 = 4;

    let mut decoder = VideoDecoder::open(&path)
        .output_format(PixelFormat::Rgba)
        .hardware_accel(HardwareAccel::None)
        .thread_count(4)
        .build()
        .unwrap();
    let time_of_one_frame = 1.0 / decoder.frame_rate();
    let targets: Vec<Duration> = (1..=TOTAL)
        .map(|i| {
            Duration::from_millis(
                ((i * STEP) as f64 * time_of_one_frame * 1000.0).floor() as u64
            )
        })
        .collect();

    // --- extraction, exactly as the plugin does it ---
    let t = Instant::now();
    let mut frames: Vec<Vec<u8>> = Vec::with_capacity(TOTAL as usize);
    for target in &targets {
        if let Ok(Some(frame)) = decoder.thumbnail_at_exact(*target, W, H) {
            frames.push(frame.data());
        }
    }
    let extract = t.elapsed();

    // --- encoding, exactly the plugin's config ---
    let webpconfig = EncodingConfig {
        encoding_type: webp_animation::EncodingType::Lossy(
            webp_animation::LossyEncodingConfig {
                alpha_quality: 50,
                alpha_filtering: 2,
                sns_strength: 70,
                filter_strength: 100,
                preprocessing: true,
                filter_type: 1,
                // Mirrors the production config above; was 10 before the
                // pass fix, which is why this bench has to be kept in step.
                pass: 1,
                ..Default::default()
            },
        ),
        quality: 50.0,
        method: 6,
    };
    use webp_animation::{Encoder, EncoderOptions};
    let t = Instant::now();
    let mut encoder = Encoder::new_with_options(
        (W, H),
        EncoderOptions {
            kmin: 3,
            kmax: 5,
            encoding_config: Some(webpconfig),
            ..Default::default()
        },
    )
    .unwrap();
    for (cnt, frame) in frames.iter().enumerate() {
        encoder
            .add_frame(frame, (cnt * 4).try_into().unwrap())
            .unwrap();
    }
    let out = encoder
        .finalize((frames.len() * 4).try_into().unwrap())
        .unwrap();
    let encode = t.elapsed();

    let total = extract + encode;
    println!(
        "\nBENCH video thumbnail pipeline split ({} frames @ {W}x{H})",
        frames.len()
    );
    println!(
        "  extraction (50x thumbnail_at_exact): {:>8.1} ms  ({:>4.1}%)",
        extract.as_secs_f64() * 1_000.0,
        extract.as_secs_f64() / total.as_secs_f64() * 100.0
    );
    println!(
        "  encoding   (animated webp):        {:>8.1} ms  ({:>4.1}%)",
        encode.as_secs_f64() * 1_000.0,
        encode.as_secs_f64() / total.as_secs_f64() * 100.0
    );
    println!(
        "  total:                              {:>8.1} ms  -> {} bytes webp",
        total.as_secs_f64() * 1_000.0,
        out.len()
    );
}

/// Times the video thumbnail path, which is what every redgifs download
/// goes through: `on_download` hands the whole file to
/// `create_thumbnails_dynamic`, and for `Kind::Video` that seeks and decodes
/// 50 separate frames before encoding them all as an animated webp.
///
/// Manual benchmark because it needs ffmpeg and takes seconds per run.
#[test]
#[ignore = "manual benchmark: video thumbnail cost per file"]
fn video_thumbnail_cost_bench() {
    let bytes = include_bytes!("../../tests/assets/test.mp4");
    println!(
        "test.mp4: {} bytes, format {:?}",
        bytes.len(),
        FileFormat::from_bytes(&bytes[..])
    );

    // Warm up once so process/library init is not counted as per-file cost.
    let t = Instant::now();
    let first = create_thumbnails_dynamic(
        Cursor::new(bytes.to_vec()),
        &ThumbnailSize::Custom((32, 32)),
    );
    println!(
        "  run 1 (incl. ffmpeg init): {:>8.1} ms  -> {:?}",
        t.elapsed().as_secs_f64() * 1_000.0,
        first.as_ref().map(|v| v.len()).map_err(|e| e.to_string())
    );

    for index in 2..=4 {
        let t = Instant::now();
        let out = create_thumbnails_dynamic(
            Cursor::new(bytes.to_vec()),
            &ThumbnailSize::Custom((32, 32)),
        );
        println!(
            "  run {index} @32x32: {:>8.1} ms  -> {} byte webp",
            t.elapsed().as_secs_f64() * 1_000.0,
            out.map(|v| v.len()).unwrap_or(0)
        );
    }

    // The size the plugin actually asks for.
    let t = Instant::now();
    let full = create_thumbnails_dynamic(
        Cursor::new(bytes.to_vec()),
        &ThumbnailSize::Custom((250, 250)),
    );
    println!(
        "  @250x250 (what the plugin uses): {:>8.1} ms  -> {} byte webp",
        t.elapsed().as_secs_f64() * 1_000.0,
        full.as_ref().map(|v| v.len()).unwrap_or(0)
    );

    // The same work on an image, for contrast: the video path is the one
    // that runs 50 frame seeks.
    let png = include_bytes!("../../tests/assets/test.png");
    let t = Instant::now();
    let _ =
        create_thumbnails_dynamic(Cursor::new(png.to_vec()), &ThumbnailSize::Custom((32, 32)));
    println!(
        "  image ({} bytes) @32x32, for contrast: {:>8.1} ms",
        png.len(),
        t.elapsed().as_secs_f64() * 1_000.0
    );
}

#[test]
fn video_temp_file_is_removed_after_processing() {
    let temp_dir = tempfile::tempdir().unwrap();
    let result = create_thumbnails_dynamic_in(
        Cursor::new(include_bytes!("../../tests/assets/test.mp4")),
        &ThumbnailSize::Custom((32, 32)),
        temp_dir.path(),
    );

    assert!(result.is_ok() || matches!(result, Err(ThumbError::Unsupported(_))));
    assert_eq!(std::fs::read_dir(temp_dir.path()).unwrap().count(), 0);
}
