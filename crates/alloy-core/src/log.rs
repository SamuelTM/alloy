//! Messages for the user, written to the error output.

use std::sync::LazyLock;
use std::sync::mpsc::{SyncSender, sync_channel};

/// Messages that can wait for a paused terminal. The next ones are lost.
const CAPACITY: usize = 1000;

static WRITER: LazyLock<SyncSender<String>> = LazyLock::new(|| {
    let (sender, receiver) = sync_channel::<String>(CAPACITY);
    std::thread::spawn(move || {
        for message in receiver {
            eprintln!("{message}");
        }
    });
    sender
});

/// Never blocks. A terminal can pause whoever writes to it, for example while
/// text is selected in a Windows console, and that must not stop the jobs.
pub fn log(message: String) {
    let _ = WRITER.try_send(message);
}
