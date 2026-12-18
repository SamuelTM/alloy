//! A job written in Rust: counts the prime numbers in a range.
//!
//! Build it into a WebAssembly module, which any worker runs, whatever its system:
//!
//!     cargo build --release --target wasm32-unknown-unknown

/// The work of the job. The input and the output are bytes in the format that you
/// choose. Here, the input is the text "first last", and the output is a number.
fn work(input: &[u8]) -> Vec<u8> {
    let text = std::str::from_utf8(input).expect("the input must be text");
    let (first, last) = text
        .split_once(' ')
        .expect("the input must have two numbers");
    let numbers = first.parse::<u64>().unwrap()..last.parse::<u64>().unwrap();
    let count = numbers.filter(|number| is_prime(*number)).count();
    count.to_string().into_bytes()
}

fn is_prime(number: u64) -> bool {
    let divisors = (2..).take_while(|divisor| divisor * divisor <= number);
    number >= 2
        && divisors
            .into_iter()
            .all(|divisor| !number.is_multiple_of(divisor))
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
