//! Blob keys (`SCHEMA.md`, layer 3) and blob references (layer 4).

use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// What a blob reference starts with: `hyperrss-blob:` followed by a [`BlobKey`].
pub const BLOB_REFERENCE_PREFIX: &str = "hyperrss-blob:";

/// The key of a blob in [`KeyedBlobs`](crate::KeyedBlobs): the lowercase hex SHA-256 of its bytes,
/// so the same bytes always get the same key and a key always means the same bytes.
///
/// [`Display`](fmt::Display) and [`FromStr`] use the bare hex. **In JSON it is written as a blob
/// reference**, `hyperrss-blob:<hex>` (see [`BlobKey::to_reference`]), because JSON is where kinds
/// refer to blobs, and the prefix lets a reader tell a blob apart from a URL.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobKey(String);

/// A string that is not a [`BlobKey`]: 64 lowercase hex digits.
#[derive(Error, Debug, Clone, PartialEq, Eq)]
#[error("{0:?} is not a blob key, which is 64 lowercase hex digits")]
pub struct InvalidBlobKey(pub String);

/// A string that is not a blob reference: `hyperrss-blob:` followed by a [`BlobKey`].
#[derive(Error, Debug, Clone, PartialEq, Eq)]
#[error("{0:?} is not a blob reference, which is {BLOB_REFERENCE_PREFIX} and a blob key")]
pub struct InvalidBlobReference(pub String);

/// Works out a [`BlobKey`] from a blob's bytes as they arrive, for a blob too large to hold in
/// memory: [`BlobHasher::update`] with each piece in order, then [`BlobHasher::finish`].
#[derive(Debug, Clone, Default)]
pub struct BlobHasher(Sha256);

impl BlobHasher {
    /// Take in the next piece of the blob.
    pub fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    /// The key of the blob made of every piece taken in.
    pub fn finish(self) -> BlobKey {
        BlobKey(data_encoding::HEXLOWER.encode(&self.0.finalize()))
    }
}

impl BlobKey {
    /// The key of a blob with these bytes.
    pub fn of_blob(blob: &[u8]) -> Self {
        let mut hasher = BlobHasher::default();
        hasher.update(blob);
        hasher.finish()
    }

    /// The key as 64 lowercase hex digits, which are also its bytes in `blob_keys`.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The blob reference to this blob: `hyperrss-blob:<hex>`.
    pub fn to_reference(&self) -> String {
        format!("{BLOB_REFERENCE_PREFIX}{}", self.0)
    }

    /// The key a blob reference names.
    pub fn from_reference(reference: &str) -> Result<Self, InvalidBlobReference> {
        reference
            .strip_prefix(BLOB_REFERENCE_PREFIX)
            .and_then(|hex| hex.parse().ok())
            .ok_or_else(|| InvalidBlobReference(reference.to_string()))
    }
}

impl FromStr for BlobKey {
    type Err = InvalidBlobKey;

    fn from_str(hex: &str) -> Result<Self, Self::Err> {
        let is_lowercase_hex = |byte: &u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
        if hex.len() == 64 && hex.as_bytes().iter().all(is_lowercase_hex) {
            Ok(Self(hex.to_string()))
        } else {
            Err(InvalidBlobKey(hex.to_string()))
        }
    }
}

impl fmt::Display for BlobKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Serialize for BlobKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_reference())
    }
}

impl<'de> Deserialize<'de> for BlobKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let reference = String::deserialize(deserializer)?;
        Self::from_reference(&reference).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// SHA-256 of the empty string.
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    #[test]
    fn a_blob_key_is_the_lowercase_hex_sha256_of_the_bytes() {
        assert_eq!(BlobKey::of_blob(b"").as_str(), EMPTY_SHA256);
    }

    #[test]
    fn in_json_a_blob_key_is_a_blob_reference() {
        let key = BlobKey::of_blob(b"");
        let json = serde_json::to_value(&key).unwrap();
        assert_eq!(json, format!("hyperrss-blob:{EMPTY_SHA256}"));
        assert_eq!(serde_json::from_value::<BlobKey>(json).unwrap(), key);
    }

    #[test]
    fn only_64_lowercase_hex_digits_are_a_blob_key() {
        assert!(EMPTY_SHA256.parse::<BlobKey>().is_ok());
        assert!(EMPTY_SHA256.to_uppercase().parse::<BlobKey>().is_err());
        assert!(EMPTY_SHA256[1..].parse::<BlobKey>().is_err());
        assert!(format!("{EMPTY_SHA256}0").parse::<BlobKey>().is_err());
        assert!(serde_json::from_value::<BlobKey>(EMPTY_SHA256.into()).is_err());
        assert!(BlobKey::from_reference(&format!("https://{EMPTY_SHA256}")).is_err());
    }
}
