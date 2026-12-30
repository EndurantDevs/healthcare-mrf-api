use crate::source_witness;
use std::io;
use std::sync::{Mutex, MutexGuard};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScannerFailureCode {
    WitnessPayloadLimit,
    ScannerFailure,
}

impl ScannerFailureCode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::WitnessPayloadLimit => "witness_payload_limit",
            Self::ScannerFailure => "scanner_failure",
        }
    }
}

pub(crate) fn classify_scanner_failure(error: &io::Error) -> ScannerFailureCode {
    if source_witness::is_capacity_failure(error) {
        ScannerFailureCode::WitnessPayloadLimit
    } else {
        ScannerFailureCode::ScannerFailure
    }
}

pub(crate) fn scanner_failure_code(error: &io::Error) -> &'static str {
    classify_scanner_failure(error).as_str()
}

pub(crate) fn lock_mutex<'a, T>(
    mutex: &'a Mutex<T>,
    name: &'static str,
) -> io::Result<MutexGuard<'a, T>> {
    mutex
        .lock()
        .map_err(|_| io::Error::other(format!("{name} mutex is poisoned")))
}
