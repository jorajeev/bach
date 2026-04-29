//! Binary execution trace for the `task-trace` feature.
//!
//! Set `BACH_TRACE=/path/to/output.bachtrace` before running to record a trace,
//! or call [`init_to_path`] explicitly.
//!
//! # File format
//!
//! ```text
//! Header (8 bytes): b"BACH" version:u8=2 reserved:[u8;3]
//!
//! Records (streaming, written after each microstep):
//!   0x01 SPAWN         trace_id:varuint  sig_hash:[u8;8]le  sim_ticks:varuint  name_len:u8  name:[u8]
//!   0x02 FINISH        trace_id:varuint
//!   0x03 ABORT         trace_id:varuint
//!   0x04 MICROSTEP     sim_ticks_delta:varuint          (start of microstep)
//!   0x05 POLL          trace_id:varuint  wall_ns:varuint  num_woken:u8  [woken_id:varuint]
//!   0x06 MICROSTEP_END total_ns:varuint                 (end of microstep; bach_ns = total - sum(poll wall_ns))
//!   0x07 TIME_ADVANCE  ticks:varuint
//! ```
//!
//! `sig_hash` is a stable FNV-1a hash of (spawn_site_file, line, column,
//! parent_sig_hash, per-parent-per-site spawn counter). It is identical across
//! repeated runs of the same binary, enabling cross-run metric correlation.
//!
//! All integers are unsigned LEB128. POLL records appear between a MICROSTEP /
//! MICROSTEP_END pair. SPAWN/FINISH/ABORT can appear anywhere. The runnable set
//! at any point equals the union of all tasks spawned but not yet finished or
//! aborted whose wakeup (via `woken_id`) has been recorded but whose poll has
//! not yet been recorded in the current microstep.

use std::{
    cell::RefCell,
    fs::File,
    io::{BufWriter, Write},
};

const MAGIC: &[u8; 4] = b"BACH";
const VERSION: u8 = 2;

const TAG_SPAWN: u8 = 0x01;
const TAG_FINISH: u8 = 0x02;
const TAG_ABORT: u8 = 0x03;
const TAG_MICROSTEP: u8 = 0x04;
const TAG_POLL: u8 = 0x05;
const TAG_MICROSTEP_END: u8 = 0x06;
const TAG_TIME_ADVANCE: u8 = 0x07;

// 64 KiB write buffer — large enough to absorb bursts without excess memory.
const BUF_CAPACITY: usize = 64 * 1024;

thread_local! {
    static WRITER: RefCell<Option<TraceWriter>> = const { RefCell::new(None) };

    /// Trace ID of the task currently being polled (set around each `poll` call).
    pub(crate) static CURRENT_POLL_ID: RefCell<Option<u64>> = const { RefCell::new(None) };

    /// Tasks woken during the current poll, collected by [`task_woken`].
    pub(crate) static WOKEN_TASKS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

struct TraceWriter {
    writer: BufWriter<File>,
    /// Last sim_ticks seen, for delta encoding in MICROSTEP records.
    last_sim_ticks: u64,
}

impl TraceWriter {
    fn open(path: &str) -> std::io::Result<Self> {
        let file = File::create(path)?;
        let mut writer = BufWriter::with_capacity(BUF_CAPACITY, file);
        writer.write_all(MAGIC)?;
        writer.write_all(&[VERSION, 0, 0, 0])?;
        Ok(Self {
            writer,
            last_sim_ticks: 0,
        })
    }

    fn write_varuint(&mut self, mut v: u64) {
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                let _ = self.writer.write_all(&[byte]);
                break;
            }
            let _ = self.writer.write_all(&[byte | 0x80]);
        }
    }

    fn record_spawn(&mut self, trace_id: u64, sig_hash: u64, sim_ticks: u64, name: &str) {
        let name_bytes = name.as_bytes();
        let name_len = name_bytes.len().min(255) as u8;
        let _ = self.writer.write_all(&[TAG_SPAWN]);
        self.write_varuint(trace_id);
        // sig_hash is written as fixed 8-byte little-endian: hash values are
        // uniformly distributed, so varuint would not save space.
        let _ = self.writer.write_all(&sig_hash.to_le_bytes());
        self.write_varuint(sim_ticks);
        let _ = self.writer.write_all(&[name_len]);
        let _ = self.writer.write_all(&name_bytes[..name_len as usize]);
    }

    fn record_finish(&mut self, trace_id: u64) {
        let _ = self.writer.write_all(&[TAG_FINISH]);
        self.write_varuint(trace_id);
    }

    fn record_abort(&mut self, trace_id: u64) {
        let _ = self.writer.write_all(&[TAG_ABORT]);
        self.write_varuint(trace_id);
    }

    fn record_microstep_start(&mut self, sim_ticks: u64) {
        let delta = sim_ticks.saturating_sub(self.last_sim_ticks);
        self.last_sim_ticks = sim_ticks;
        let _ = self.writer.write_all(&[TAG_MICROSTEP]);
        self.write_varuint(delta);
    }

    fn record_poll(&mut self, trace_id: u64, wall_ns: u64, woken: &[u64]) {
        let _ = self.writer.write_all(&[TAG_POLL]);
        self.write_varuint(trace_id);
        self.write_varuint(wall_ns);
        let num_woken = woken.len().min(255) as u8;
        let _ = self.writer.write_all(&[num_woken]);
        for &id in &woken[..num_woken as usize] {
            self.write_varuint(id);
        }
    }

    fn record_microstep_end(&mut self, total_ns: u64) {
        let _ = self.writer.write_all(&[TAG_MICROSTEP_END]);
        self.write_varuint(total_ns);
    }

    fn record_time_advance(&mut self, ticks: u64) {
        let _ = self.writer.write_all(&[TAG_TIME_ADVANCE]);
        self.write_varuint(ticks);
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Initialise the trace writer from the `BACH_TRACE` environment variable.
///
/// Called automatically by [`crate::executor::Executor::new`]. Idempotent —
/// subsequent calls on the same thread are no-ops.
pub fn init() {
    if let Ok(path) = std::env::var("BACH_TRACE") {
        init_to_path(&path);
    }
}

/// Initialise the trace writer to an explicit path.
///
/// Idempotent — if the writer is already open, this call does nothing.
pub fn init_to_path(path: &str) {
    WRITER.with(|w| {
        if w.borrow().is_some() {
            return;
        }
        match TraceWriter::open(path) {
            Ok(writer) => *w.borrow_mut() = Some(writer),
            Err(e) => eprintln!("bach trace: failed to open {path:?}: {e}"),
        }
    });
}

#[inline]
fn with_writer<F: FnOnce(&mut TraceWriter)>(f: F) {
    WRITER.with(|w| {
        if let Some(writer) = w.borrow_mut().as_mut() {
            f(writer);
        }
    });
}

// ---------------------------------------------------------------------------
// Recording hooks — called from supervisor, waker, executor, environment.
// ---------------------------------------------------------------------------

pub(crate) fn spawn(trace_id: u64, sig_hash: u64, sim_ticks: u64, name: &str) {
    with_writer(|w| w.record_spawn(trace_id, sig_hash, sim_ticks, name));
}

pub(crate) fn finish(trace_id: u64) {
    with_writer(|w| w.record_finish(trace_id));
}

pub(crate) fn abort(trace_id: u64) {
    with_writer(|w| w.record_abort(trace_id));
}

pub(crate) fn microstep_start(sim_ticks: u64) {
    with_writer(|w| w.record_microstep_start(sim_ticks));
}

/// Call immediately before polling a task future. Sets the thread-local that
/// [`task_woken`] reads so wakeups are attributed to this poll.
pub(crate) fn poll_begin(trace_id: u64) {
    CURRENT_POLL_ID.with(|c| *c.borrow_mut() = Some(trace_id));
    WOKEN_TASKS.with(|t| t.borrow_mut().clear());
}

/// Call immediately after polling a task future. Writes a POLL record with the
/// elapsed wall-clock time and any tasks that were woken during the poll.
pub(crate) fn poll_end(trace_id: u64, wall_ns: u64) {
    CURRENT_POLL_ID.with(|c| *c.borrow_mut() = None);
    WOKEN_TASKS.with(|t| {
        let woken = t.borrow();
        with_writer(|w| w.record_poll(trace_id, wall_ns, &woken));
    });
}

pub(crate) fn microstep_end(total_ns: u64) {
    with_writer(|w| w.record_microstep_end(total_ns));
}

pub(crate) fn time_advance(ticks: u64) {
    with_writer(|w| w.record_time_advance(ticks));
}

/// Flush any buffered trace data to disk. Call after the simulation completes
/// and before reading the trace file in the same process.
pub fn flush() {
    WRITER.with(|w| {
        if let Some(writer) = w.borrow_mut().as_mut() {
            let _ = writer.writer.flush();
        }
    });
}

/// Called from [`crate::task::waker::ForTask::wake_by_ref`] when a task
/// queues itself to run. Records which task was woken so POLL records can
/// answer "task A ran and enabled task B".
///
/// Only records when a poll is currently in progress on this thread.
pub(crate) fn task_woken(woken_trace_id: u64) {
    CURRENT_POLL_ID.with(|c| {
        if c.borrow().is_some() {
            WOKEN_TASKS.with(|t| t.borrow_mut().push(woken_trace_id));
        }
    });
}
