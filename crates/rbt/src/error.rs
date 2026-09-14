//! Typed public errors for library hosts (ADR-011).
//!
//! Engine internals still use `anyhow` in many call sites. New control-flow
//! errors (partition fallback, identity clash, skip/receipt) are [`RbtError`].
//! Downcast from `anyhow::Error` with [`RbtError::from_anyhow`] or
//! `err.downcast_ref::<RbtError>()`.

use thiserror::Error;

/// Stable library error with `E_RBT_*` codes (matchable; [`Self::code`]).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RbtError {
    /// Default [`crate::RustModel::execute_partition`] — engine falls back to `execute()`.
    #[error(
        "E_RBT_RUST_PARTITION: execute_partition not implemented for '{0}'. \
         Override RustModel::execute_partition for partition-local kernels, \
         or rely on execute() mega/fallback path."
    )]
    PartitionNotImplemented(String),

    /// Identity var also bound as a templating run var (ADR-010).
    #[error("E_RBT_IDENTITY: {0}")]
    Identity(String),

    #[error("E_RBT_VAR_MULTI: {0}")]
    VarMulti(String),

    #[error("E_RBT_VAR: {0}")]
    Var(String),

    #[error("E_RBT_RECEIPT: {0}")]
    Receipt(String),

    #[error("E_RBT_SKIP: {0}")]
    Skip(String),

    /// Named [`crate::Pipeline`] IR: cycles, unknown edges, duplicate graph names.
    #[error("E_RBT_PIPELINE: {0}")]
    Pipeline(String),

    #[error("E_RBT_ADAPTER_DUP: {0}")]
    AdapterDup(String),

    #[error("E_RBT_SOURCE_FORMAT: {0}")]
    SourceFormat(String),

    /// Bridge for remaining anyhow sites (not for new matchable codes).
    #[error("{0}")]
    Other(#[from] anyhow::Error),
}

impl RbtError {
    /// Stable code token (`E_RBT_RUST_PARTITION`, …).
    pub fn code(&self) -> &'static str {
        match self {
            Self::PartitionNotImplemented(_) => "E_RBT_RUST_PARTITION",
            Self::Identity(_) => "E_RBT_IDENTITY",
            Self::VarMulti(_) => "E_RBT_VAR_MULTI",
            Self::Var(_) => "E_RBT_VAR",
            Self::Receipt(_) => "E_RBT_RECEIPT",
            Self::Skip(_) => "E_RBT_SKIP",
            Self::Pipeline(_) => "E_RBT_PIPELINE",
            Self::AdapterDup(_) => "E_RBT_ADAPTER_DUP",
            Self::SourceFormat(_) => "E_RBT_SOURCE_FORMAT",
            Self::Other(_) => "E_RBT_OTHER",
        }
    }

    pub fn is_partition_not_implemented(&self) -> bool {
        matches!(self, Self::PartitionNotImplemented(_))
    }

    /// Downcast an anyhow chain to [`RbtError`] when present.
    pub fn from_anyhow(err: &anyhow::Error) -> Option<&Self> {
        err.downcast_ref::<RbtError>()
    }
}

/// True when `execute_partition` returned the default “not implemented” signal.
///
/// Prefers a typed [`RbtError::PartitionNotImplemented`] downcast; falls back to
/// message matching for errors built before ADR-011.
pub fn is_partition_not_implemented(err: &anyhow::Error) -> bool {
    if let Some(e) = RbtError::from_anyhow(err) {
        return e.is_partition_not_implemented();
    }
    let s = format!("{err:#}");
    s.contains("E_RBT_RUST_PARTITION") && s.contains("not implemented")
}
