//! The error a batched store read reports.
//!
//! A page batch runs several statements inside one read-only transaction; when one of them
//! fails, the caller receives the flattened database error so a test can still assert the
//! SQLSTATE without depending on `sqlx::Error` being cloneable across a batch's optional
//! outcomes.

/// A database failure flattened into a cloneable value.
#[derive(Debug, Clone, thiserror::Error)]
pub enum StoreError {
    /// The database refused the statement. `code` is the SQLSTATE when there is one.
    #[error("database error: {message}")]
    Db {
        code: Option<String>,
        constraint: Option<String>,
        message: String,
    },
}

impl StoreError {
    /// The SQLSTATE, when the failure came from the database.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Db { code, .. } => code.as_deref(),
        }
    }
}

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(database) => Self::Db {
                code: database.code().map(std::borrow::Cow::into_owned),
                constraint: database.constraint().map(str::to_owned),
                message: database.message().to_owned(),
            },
            other => Self::Db {
                code: None,
                constraint: None,
                message: other.to_string(),
            },
        }
    }
}
