use serde::Serialize;
use std::borrow::Borrow;
use std::fmt;
use std::ops::Deref;

/// Names the node an event belongs to, usually by its account id. Events that belong to no node
/// have a descriptive name instead, like "Adhoc".
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Identifier(String);

impl From<&str> for Identifier {
    fn from(identifier: &str) -> Self {
        Self(identifier.to_string())
    }
}

impl Deref for Identifier {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for Identifier {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
