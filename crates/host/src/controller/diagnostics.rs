//! Bounded, non-authoritative observations. No owner, text or runtime is kept.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
pub(crate) struct Counters {
    pub rejected_frames: AtomicUsize,
    pub mismatches: AtomicUsize,
    pub receipt_errors: AtomicUsize,
}
impl Counters {
    #[cfg(test)]
    pub(crate) fn mismatches(&self) -> usize {
        self.mismatches.load(Ordering::Relaxed)
    }
    #[cfg(test)]
    pub(crate) fn receipt_errors(&self) -> usize {
        self.receipt_errors.load(Ordering::Relaxed)
    }
}

/// Counts only; this value is not a completion or execution receipt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiagnosticSnapshot {
    pub rejected_frames: usize,
    pub dispatch_mismatches: usize,
    pub receipt_errors: usize,
}

/// Read-only counters for one controller, independent of session ownership.
#[derive(Clone)]
pub struct RunDiagnostics(pub(super) Arc<Counters>);
impl RunDiagnostics {
    /// Counts are final only after the stream is drained to its end; a read
    /// before that is partial. The three atomic loads are not one atomic snapshot.
    pub fn read(&self) -> DiagnosticSnapshot {
        DiagnosticSnapshot {
            rejected_frames: self.0.rejected_frames.load(Ordering::Relaxed),
            dispatch_mismatches: self.0.mismatches.load(Ordering::Relaxed),
            receipt_errors: self.0.receipt_errors.load(Ordering::Relaxed),
        }
    }
}
