//! Custom error types.

use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;

use nixrs::store_path::{ParseStorePathError, StorePathNameError};
use snafu::{Backtrace, Snafu};

pub type ThoplyResult<T> = Result<T, ThoplyError>;

#[non_exhaustive]
#[derive(Debug, Snafu)]
pub enum ThoplyError {
    #[snafu(display("I/O Error: {}", error))]
    IoError { error: std::io::Error },

    #[snafu(display("Cap'n Proto Error: {}", error))]
    CapError { error: capnp::Error },

    #[snafu(display("Nixrs Daemon Error: {}", error))]
    DaemonError { error: nixrs::daemon::DaemonError },

    #[snafu(display("Nix store path name Error: {}", error))]
    StorePathNameError { error: StorePathNameError },

    #[snafu(display("Nix returned invalid response: {}", output))]
    BadOutput { output: String },

    #[snafu(display("Child process exited with error code: {}", exit_code))]
    ChildFailure {
        exit_code: i32,
        backtrace: Backtrace,
    },

    #[snafu(display("Child process was killed by signal {}", signal))]
    ChildKilled { signal: i32, backtrace: Backtrace },

    #[snafu(display("This operation is not supported"))]
    Unsupported,

    #[snafu(display("Invalid Nix store path {error}"))]
    InvalidStorePath { error: ParseStorePathError },

    #[snafu(display("Some attributes failed to evaluate"))]
    AttributeEvaluationError,

    #[snafu(display("Invalid NixOS system profile"))]
    InvalidProfile,

    #[snafu(display("Could not determine current profile"))]
    FailedToGetCurrentProfile,

    #[snafu(display("Current Nix version does not support Flakes"))]
    NoFlakesSupport,

    #[snafu(display("Don't know how to connect to the node"))]
    NoTargetHost,

    #[snafu(display("Node name cannot be empty"))]
    EmptyNodeName,

    #[snafu(display("Filter rule cannot be empty"))]
    EmptyFilterRule,

    #[snafu(display("Deployment already executed"))]
    DeploymentAlreadyExecuted,

    #[snafu(display("Unknown error: {}", message))]
    Unknown { message: String },

    #[snafu(display("Exec failed on {} hosts", n_hosts))]
    ExecError { n_hosts: usize },
}

impl From<StorePathNameError> for ThoplyError {
    fn from(error: StorePathNameError) -> Self {
        Self::StorePathNameError { error }
    }
}

impl From<ParseStorePathError> for ThoplyError {
    fn from(error: ParseStorePathError) -> Self {
        Self::InvalidStorePath { error }
    }
}

impl From<std::io::Error> for ThoplyError {
    fn from(error: std::io::Error) -> Self {
        Self::IoError { error }
    }
}

impl From<capnp::Error> for ThoplyError {
    fn from(error: capnp::Error) -> Self {
        Self::CapError { error }
    }
}

impl From<nixrs::daemon::DaemonError> for ThoplyError {
    fn from(error: nixrs::daemon::DaemonError) -> Self {
        Self::DaemonError { error }
    }
}

impl From<ThoplyError> for capnp::Error {
    fn from(error: ThoplyError) -> Self {
        if let ThoplyError::CapError { error } = error {
            error
        } else {
            capnp::Error::failed(error.to_string())
        }
    }
}

impl From<ExitStatus> for ThoplyError {
    fn from(status: ExitStatus) -> Self {
        match status.code() {
            Some(exit_code) => ChildFailureSnafu { exit_code }.build(),
            None => ChildKilledSnafu {
                signal: status.signal().unwrap(),
            }
            .build(),
        }
    }
}

impl ThoplyError {
    pub fn unknown(error: Box<dyn std::error::Error>) -> Self {
        let message = error.to_string();
        Self::Unknown { message }
    }
}
