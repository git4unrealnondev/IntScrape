//! # Thumbnailer
//!
//! This crate can be used to generate thumbnails for all kinds of files.
//!
//! Example:
//! ```
//! use thumbnailer::{create_thumbnails_dynamic, ThumbnailSize};
//! use std::fs::File;
//! use std::io::BufReader;
//! let file = File::open("tests/assets/test.png").unwrap();
//! let reader = BufReader::new(file);
//! let thumbnail = create_thumbnails_dynamic(reader, &ThumbnailSize::Small).unwrap();
//! ```
use crate::error::{ThumbError, ThumbResult};
//use crate::formats::get_base_image;
use crate::formats::image_format::read_image;
use avio::{HardwareAccel, PixelFormat, VideoDecoder};
use file_format::{FileFormat, Kind};
use image::{DynamicImage, EncodableLayout, GenericImageView, ImageFormat};
pub use size::ThumbnailSize;
use std::{
    io::{self, BufRead, Seek, Write},
    path::Path,
    sync::Once,
    time::Duration,
};
use tempfile::NamedTempFile;
use webp_animation::EncodingConfig;

pub mod error;
mod formats;
mod size;
pub(crate) mod utils;

static QUIET_FFMPEG_LOGGING: Once = Once::new();

fn suppress_ffmpeg_logging() {
    QUIET_FFMPEG_LOGGING.call_once(|| unsafe {
        ff_sys::av_log_set_level(ff_sys::AV_LOG_QUIET);
    });
}

#[derive(Clone, Debug)]
pub struct Thumbnail {
    inner: DynamicImage,
    mime: FileFormat,
}

impl Thumbnail {
    /// Writes the bytes of the image in a png format
    pub fn write_png<W: Write + Seek>(self, writer: &mut W) -> ThumbResult<()> {
        let image = DynamicImage::ImageRgba8(self.inner.into_rgba8());
        image.write_to(writer, ImageFormat::Png)?;

        Ok(())
    }

    ///
    /// Gives internal dynamic image object
    ///
    pub fn return_dynamic_img(self) -> DynamicImage {
        self.inner
    }

    /// Writes the bytes of the image in a jpeg format
    pub fn write_jpeg<W: Write + Seek>(self, writer: &mut W, quality: u8) -> ThumbResult<()> {
        let image = DynamicImage::ImageRgb8(self.inner.into_rgb8());
        let mut encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(writer, quality);
        encoder.encode_image(&image)?;

        Ok(())
    }
    /// Writes the bytes of the image in a webp format
    #[cfg(feature = "webp")]
    pub fn write_webp<W: Write + Seek>(self, writer: &mut W) -> ThumbResult<()> {
        use image::EncodableLayout;
        use webp;
        let image = DynamicImage::ImageRgba8(self.inner.into_rgba8());
        let webp = webp::Encoder::from_image(&image).unwrap();
        let out = webp.encode(70.0);
        writer.write_all(out.as_bytes()).unwrap();
        Ok(())
    }

    /// Returns the fileformat that it's parsed
    pub fn return_fileformat(&self) -> FileFormat {
        self.mime
    }

    /// Returns the size of the thumbnail as width,  height
    pub fn size(&self) -> (u32, u32) {
        self.inner.dimensions()
    }
}

enum Format {
    Image,
    Video,
    AnimatedWebp,
    Other,
}

/// Returns true for an animated WebP (RIFF/WEBP with a `VP8X` chunk whose
/// animation flag is set). The `webp` crate can only decode still images, so
/// these need the animated decoder instead.
fn is_animated_webp(bytes: &[u8]) -> bool {
    const ANIMATION_FLAG: u8 = 0x02;
    bytes.len() >= 21
        && &bytes[0..4] == b"RIFF"
        && &bytes[8..12] == b"WEBP"
        && &bytes[12..16] == b"VP8X"
        && bytes[20] & ANIMATION_FLAG != 0
}

/// Builds the animated-webp encoder used for both video and animated image
/// thumbnails.
fn animation_encoder(width: u32, height: u32) -> webp_animation::Encoder {
    use webp_animation::Encoder;
    use webp_animation::EncoderOptions;

    let webpconfig = EncodingConfig {
        encoding_type: webp_animation::EncodingType::Lossy(webp_animation::LossyEncodingConfig {
            alpha_quality: 50,
            alpha_filtering: 2,
            sns_strength: 70,
            filter_strength: 100,
            preprocessing: true,
            filter_type: 1,
            // libwebp's default, and previously 10 here. Do not
            // raise this without reading this first.
            //
            // `pass` is NOT a quality or effort knob. It is how many
            // rate-distortion refinement passes libwebp runs while
            // searching for a quantiser step `q` that hits a size or
            // PSNR *target*. It only does anything alongside
            // `target_size` or `target_psnr`.
            //
            // Both are left at 0 here, so `webp_enc.c` sets
            // `do_search_ = 0`, and `ComputeNextQ` -- the only code
            // that advances `q` -- sits behind `if (do_search)` in
            // both pass loops (frame_enc.c). So the loops cannot
            // converge and never set `is_last_pass`: they just run
            // the full macroblock decimate/tokenise/quantise walk
            // `pass` times over identical pixels at an identical
            // `q`. At pass=10, nine of those passes were pure waste,
            // and pass alone dominated the cost.
            //
            // Measured: one 250x250 frame took 533 ms at pass=10 vs
            // 123 ms at pass=1 (4.3x). Over the 50 frames of an
            // animated thumbnail that is ~24 s vs ~3 s, and the
            // encode was 94.6% of the whole video-thumbnail cost.
            // `webp_knob_bench` also shows threading, sns_strength,
            // filter_strength and preprocessing are each within 3%
            // here, i.e. noise. Output size is unaffected in
            // practice (the animation came out 0.12% *smaller*).
            //
            // If you ever want a hard byte target, set
            // `target_size` and *then* a higher pass is meaningful.
            pass: 1,
            ..Default::default()
        }),
        quality: 50.0,
        // Note: `webp_animation`'s `apply_to` never copies `method` onto
        // the libwebp config, so this has no effect -- pass=4 (the
        // `WebPConfigInit` default) is what actually runs. Measured
        // identical output bytes at method 4 and method 6 in
        // `webp_knob_bench`. Left as-is to keep this change to the one
        // setting that does anything.
        method: 6,
    };

    Encoder::new_with_options(
        (width, height),
        EncoderOptions {
            kmin: 3,
            kmax: 5,
            encoding_config: Some(webpconfig),
            ..Default::default()
        },
    )
    .unwrap()
}

pub fn create_thumbnails_dynamic<R: BufRead + Seek>(
    mut reader: R,
    size: &ThumbnailSize,
) -> ThumbResult<Vec<u8>> {
    create_thumbnails_dynamic_in(&mut reader, size, Path::new("/tmp"))
}

fn create_thumbnails_dynamic_in<R: BufRead + Seek>(
    mut reader: R,
    size: &ThumbnailSize,
    temp_dir: &Path,
) -> ThumbResult<Vec<u8>> {
    suppress_ffmpeg_logging();

    let frate = 4;
    let temp2 = reader.fill_buf().unwrap();
    let mime = FileFormat::from_bytes(temp2);

    let (width, height) = size.dimensions();

    let mut frames: Vec<Vec<u8>> = Vec::new();

    let mut format;

    // sets bulk formats
    match mime.kind() {
        Kind::Image => {
            format = Format::Image;
        }
        Kind::Video => {
            format = Format::Video;
        }
        _ => {
            format = Format::Other;
        }
    }

    // Overrides weird format
    match mime {
        FileFormat::GraphicsInterchangeFormat
        | FileFormat::Mpeg4Part14
        | FileFormat::Mpeg4Part14Audio
        | FileFormat::Mpeg4Part14Subtitles => {
            format = Format::Video;
        }

        // `file-format` reports every WebP as `Kind::Image`, but the still-image
        // decoder (`webp` crate) returns `None` for animated WebP. Decode those
        // with libwebp's animation decoder instead.
        FileFormat::Webp if is_animated_webp(temp2) => {
            format = Format::AnimatedWebp;
        }

        _ => {}
    }

    match format {
        Format::Image => {
            if frames.is_empty() {
                let dyn_img = read_image(reader, mime)?;

                let image = DynamicImage::ImageRgba8(dyn_img.to_rgba8());
                let image =
                    image.resize_exact(width, height, image::imageops::FilterType::Lanczos3);
                let webp = webp::Encoder::from_image(&image).unwrap();

                return Ok(webp.encode(70.0).as_bytes().to_vec());
            }
        }
        Format::Video => {
            let total_frames = 50;

            let mut video_file = NamedTempFile::new_in(temp_dir)?;

            let mut buffer = Vec::new();
            reader.read_to_end(&mut buffer)?;
            video_file.write_all(&buffer)?;

            frames = Vec::with_capacity(total_frames);
            let video_file_path = video_file.path().to_path_buf();
            let step = 4;

            let mut decoder = VideoDecoder::open(&video_file_path)
                .output_format(PixelFormat::Rgba)
                .hardware_accel(HardwareAccel::None)
                .thread_count(4)
                .build()
                .map_err(|error| {
                    ThumbError::IO(io::Error::other(format!(
                        "Failed to load video at {}: {}",
                        video_file_path.display(),
                        error
                    )))
                })?;

            let time_of_one_frame = 1.0 / decoder.frame_rate();

            for i in 1..=total_frames.max(1) {
                let frame_index = i * step;
                //frames_to_get.push(frame_index);
                let frame_seek = frame_index as f64 * time_of_one_frame * 1000.0;

                if let Ok(Some(frame)) = decoder.thumbnail_at_exact(
                    Duration::from_millis(frame_seek.floor() as u64),
                    width,
                    height,
                ) {
                    frames.push(frame.data());
                }
            }
            if frames.is_empty()
                && let Ok(Some(frame)) =
                    decoder.thumbnail_at_exact(Duration::from_millis(0), width, height)
            {
                frames.push(frame.data());
            }
            let mut encoder = animation_encoder(width, height);

            if !frames.is_empty() {
                let mut last_cnt = 0;
                for (cnt, frame) in frames.iter().enumerate() {
                    encoder
                        .add_frame(frame, (cnt * frate).try_into().unwrap())
                        .unwrap();
                    last_cnt += 1;
                }
                return Ok(encoder
                    .finalize((last_cnt * frate).try_into().unwrap())
                    .unwrap()
                    .to_vec());
            }
        }

        Format::AnimatedWebp => {
            let total_frames = 50;

            let mut buffer = Vec::new();
            reader.read_to_end(&mut buffer)?;
            let decoder = webp_animation::Decoder::new(&buffer).map_err(|error| {
                ThumbError::IO(io::Error::other(format!(
                    "Failed to decode animated webp: {error:?}"
                )))
            })?;

            frames = Vec::with_capacity(total_frames);

            for frame in decoder.into_iter().take(total_frames) {
                let (frame_width, frame_height) = frame.dimensions();
                let Some(image) =
                    image::RgbaImage::from_raw(frame_width, frame_height, frame.data().to_vec())
                else {
                    continue;
                };
                let resized = image::imageops::resize(
                    &image,
                    width,
                    height,
                    image::imageops::FilterType::Lanczos3,
                );
                frames.push(resized.into_raw());
            }

            if !frames.is_empty() {
                let mut encoder = animation_encoder(width, height);
                for (cnt, frame) in frames.iter().enumerate() {
                    encoder
                        .add_frame(frame, (cnt * frate).try_into().unwrap())
                        .unwrap();
                }
                return Ok(encoder
                    .finalize((frames.len() * frate).try_into().unwrap())
                    .unwrap()
                    .to_vec());
            }
        }

        Format::Other => {}
    }
    ThumbResult::Err(error::ThumbError::Unsupported(mime))
}

#[cfg(test)]
#[path = "tests/lib.rs"]
mod tests;
