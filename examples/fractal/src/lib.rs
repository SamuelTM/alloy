//! A job written in Rust: draws one tile of a Julia set, which is a fractal.
//!
//! Build it into a WebAssembly module, which any worker runs, whatever its system:
//!
//!     cargo build --release --target wasm32-unknown-unknown

/// The number that gives this Julia set its shape.
const SHAPE: (f64, f64) = (-0.7269, 0.1889);
/// Width of the part of the plane that the image shows.
const VIEW: f64 = 3.2;
/// A point this far from the center never comes back.
const FAR: f64 = 256.0;

/// The input is the text "width height left top tile_width tile_height samples
/// iterations": the size of the whole image, the tile to draw, how many points to
/// try along each side of a pixel, and how long to follow each point. The output
/// has the red, green and blue of each pixel of the tile.
fn work(input: &[u8]) -> Vec<u8> {
    let text = std::str::from_utf8(input).expect("the input must be text");
    let numbers: Vec<u32> = text
        .split(' ')
        .map(|number| number.parse().expect("the input must be numbers"))
        .collect();
    let [
        width,
        height,
        left,
        top,
        tile_width,
        tile_height,
        samples,
        iterations,
    ] = numbers[..]
    else {
        panic!("the input must have 8 numbers");
    };
    let scale = VIEW / width as f64;
    let mut pixels = Vec::with_capacity((tile_width * tile_height * 3) as usize);
    for y in top..top + tile_height {
        for x in left..left + tile_width {
            // The color of a pixel is the average of points spread inside it,
            // which makes the edges smooth.
            let mut sum = [0.0; 3];
            for sample in 0..samples * samples {
                let across = (sample % samples) as f64 + 0.5;
                let down = (sample / samples) as f64 + 0.5;
                let re = (x as f64 + across / samples as f64 - width as f64 / 2.0) * scale;
                let im = (y as f64 + down / samples as f64 - height as f64 / 2.0) * scale;
                let color = color_of(re, im, iterations);
                for (total, part) in sum.iter_mut().zip(color) {
                    *total += part;
                }
            }
            pixels.extend(sum.map(|total| (total / (samples * samples) as f64) as u8));
        }
    }
    pixels
}

/// Follows a point until it gets far away, and colors it by how long that took.
/// Points that stay close belong to the set, and are black.
fn color_of(mut re: f64, mut im: f64, iterations: u32) -> [f64; 3] {
    for step in 0..iterations {
        let distance = re * re + im * im;
        if distance > FAR * FAR {
            // The fraction makes the colors change without steps.
            let smooth = step as f64 + 1.0 - (distance.ln() / 2.0).log2();
            let shade = |shift: f64| 127.5 + 127.5 * (0.12 * smooth + shift).cos();
            return [shade(3.0), shade(3.6), shade(4.2)];
        }
        (re, im) = (re * re - im * im + SHAPE.0, 2.0 * re * im + SHAPE.1);
    }
    [0.0; 3]
}

// The rest is the same in every job. It is how the worker gives the input and
// takes the output. A module cannot open files or use the network.

/// The worker calls this first, to get space for the input.
#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: u32) -> *mut u8 {
    Box::into_raw(vec![0u8; len as usize].into_boxed_slice()).cast()
}

/// The worker calls this after it put the input in the space. The answer has the
/// address of the output in its high half, and the length in its low half.
///
/// # Safety
///
/// `input` must come from `alloc`, called with the same `len`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn run(input: *mut u8, len: u32) -> u64 {
    let input = std::ptr::slice_from_raw_parts_mut(input, len as usize);
    // SAFETY: see above.
    let input = unsafe { Box::from_raw(input) };
    let output = work(&input).leak();
    ((output.as_ptr() as u64) << 32) | output.len() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tile_has_three_bytes_for_each_pixel() {
        let tile = work(b"64 48 16 8 10 6 2 100");
        assert_eq!(tile.len(), 10 * 6 * 3);
        // The corner of the image is far from the set, and the center is inside.
        assert_ne!(work(b"64 48 0 0 1 1 1 100"), [0, 0, 0]);
        assert_eq!(work(b"64 48 32 24 1 1 1 100"), [0, 0, 0]);
    }
}
