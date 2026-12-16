use serde::{Deserialize, Serialize};
use smallstr::SmallString;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct KapellaEnvId(SmallString<[u8; 16]>);

impl KapellaEnvId {
    pub fn new(value: impl Into<SmallString<[u8; 16]>>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl AsRef<str> for KapellaEnvId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct KapellaEnv {
    pub id: KapellaEnvId,
    pub setup: String,
    /// Monotonic revision of the active run set on this master.
    #[serde(default)]
    pub snapshot: i64,
    /// Pins for finished runs can be released at the next cache access.
    #[serde(default)]
    pub active_tokens: Vec<String>,
    /// SHA-256 hex of setup body (+ watched files). Worker rebuilds env on mismatch.
    pub fingerprint: String,
    #[serde(default)]
    pub rerun_if: Option<String>,
    #[serde(default)]
    pub run_token: Option<String>,
    #[serde(default)]
    pub generation: i64,
}
