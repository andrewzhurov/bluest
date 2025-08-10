use java_spaghetti::{CastError, Local};

use self::bindings::java::lang::Throwable;
use crate::error::ErrorKind;

pub mod adapter;
pub mod characteristic;
pub mod descriptor;
pub mod device;
pub mod l2cap_channel;
pub mod service;
pub mod utils;

pub mod bindings;

/// A platform-specific device identifier.
/// On android it contains the Bluetooth address in the format `AB:CD:EF:01:23:45`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeviceId(pub(crate) String);

fn parse_mac(mac_str: &str) -> Result<[u8; 6], String> {
    let parts: Vec<&str> = mac_str.split(':').collect();

    // Verify exact 6 parts
    if parts.len() != 6 {
        return Err(format!("Invalid MAC: expected 6 parts, got {}", parts.len()));
    }

    let mut bytes = [0u8; 6];
    for (i, part) in parts.iter().enumerate() {
        // Verify each part is 2 characters
        if part.len() != 2 {
            return Err(format!("Part '{}' must be 2 characters", part));
        }
        // Parse hexadecimal byte
        bytes[i] = u8::from_str_radix(part, 16).map_err(|e| format!("Invalid hex '{}': {}", part, e))?;
    }
    Ok(bytes)
}

impl DeviceId {
    pub fn addr(&self) -> [u8; 6] {
        parse_mac(&self.0).unwrap()
    }
}

impl std::fmt::Display for DeviceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl From<Local<'_, Throwable>> for crate::Error {
    fn from(e: Local<'_, Throwable>) -> Self {
        Self::new(ErrorKind::Internal, None, format!("{e:?}"))
    }
}

impl From<CastError> for crate::Error {
    fn from(e: CastError) -> Self {
        Self::new(ErrorKind::Internal, None, format!("{e:?}"))
    }
}

struct JavaIterator<'env>(Local<'env, bindings::java::util::Iterator>);

impl<'env> Iterator for JavaIterator<'env> {
    type Item = Local<'env, bindings::java::lang::Object>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Ok(m_next_val) = self.0.next() {
            m_next_val
        } else {
            None
        }
    }
}

trait OptionExt<T> {
    fn non_null(self) -> Result<T, crate::Error>;
}

impl<T> OptionExt<T> for Option<T> {
    #[track_caller]
    fn non_null(self) -> Result<T, crate::Error> {
        self.ok_or_else(|| crate::Error::new(ErrorKind::Internal, None, "Java call unexpectedly returned null."))
    }
}
