use std::io::Cursor;

use image::{GenericImageView, ImageReader};
use thumbnailer::{ThumbnailSize, create_thumbnails_dynamic};

const PNG_BYTES: &[u8] = include_bytes!("assets/test.png");
const JPG_BYTES: &[u8] = include_bytes!("assets/test.jpg");
const WEBP_BYTES: &[u8] = include_bytes!("assets/test.webp");

#[test]
fn it_creates_a_thumbnail_for_png() {
    assert_thumbnail(PNG_BYTES, ThumbnailSize::Small);
}

#[test]
fn it_creates_a_thumbnail_for_jpeg() {
    assert_thumbnail(JPG_BYTES, ThumbnailSize::Medium);
}

#[test]
fn it_creates_a_thumbnail_for_webp() {
    assert_thumbnail(WEBP_BYTES, ThumbnailSize::Large);
}

/// Animated WebP is reported by `file-format` as a still image, which the
/// `webp` crate cannot decode, so it has to go through the animation path and
/// keep its frames.
#[test]
fn it_creates_an_animated_thumbnail_for_animated_webp() {
    use webp_animation::{Encoder, EncoderOptions};

    let (width, height) = (16, 16);
    let mut encoder =
        Encoder::new_with_options((width, height), EncoderOptions::default()).unwrap();
    for (cnt, color) in [[255u8, 0, 0], [0, 255, 0], [0, 0, 255]]
        .into_iter()
        .enumerate()
    {
        let frame: Vec<u8> = [color[0], color[1], color[2], 255]
            .into_iter()
            .cycle()
            .take((width * height * 4) as usize)
            .collect();
        encoder.add_frame(&frame, cnt as i32 * 100).unwrap();
    }
    let animated = encoder.finalize(300).unwrap();
    assert_eq!(
        webp_animation::Decoder::new(&animated)
            .unwrap()
            .into_iter()
            .count(),
        3
    );

    let output = create_thumbnails_dynamic(
        Cursor::new(animated.to_vec()),
        &ThumbnailSize::Custom((32, 32)),
    )
    .unwrap();

    let decoded = webp_animation::Decoder::new(&output).unwrap();
    assert_eq!(decoded.dimensions(), (32, 32));
    assert_eq!(decoded.into_iter().count(), 3);
}

fn assert_thumbnail(bytes: &[u8], size: ThumbnailSize) {
    let output = create_thumbnails_dynamic(Cursor::new(bytes), &size).unwrap();
    let image = ImageReader::new(Cursor::new(output))
        .with_guessed_format()
        .unwrap()
        .decode()
        .unwrap();

    assert_eq!(image.dimensions(), size.dimensions());
}
