//! The epoch sync anchor file: what a node keeps of its chain across a data
//! reset.
//!
//! A data reset deletes the store, and the node that comes back up applies an
//! epoch sync proof with no chain of its own to compare it with. The anchor
//! file is outside the store. It names the block producers that the chain
//! finalized before the reset hands over to, so that the proof can be held to
//! them.

use near_chain::Error;
use near_primitives::epoch_sync::EpochSyncAnchor;
use near_primitives::hash::CryptoHash;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use tempfile::NamedTempFile;

/// The content of the anchor file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct EpochSyncAnchorFile {
    /// The genesis of the chain the anchor was taken on.
    genesis_hash: CryptoHash,
    #[serde(flatten)]
    anchor: EpochSyncAnchor,
}

/// Reads the anchor from the file at `path`.
///
/// Returns `None` if there is no file, or if the file is from a chain with
/// another genesis, as it is when a home directory is reused for another
/// network. A file that cannot be read or parsed is an error: starting without
/// the anchor would silently drop the check it is there for.
pub fn load_epoch_sync_anchor(
    path: &Path,
    genesis_hash: &CryptoHash,
) -> Result<Option<EpochSyncAnchor>, Error> {
    let content = match fs::read(path) {
        Ok(content) => content,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            let path = path.display();
            let message = format!("failed to read the epoch sync anchor file {path}: {err}");
            return Err(Error::Other(message));
        }
    };
    let file: EpochSyncAnchorFile = match serde_json::from_slice(&content) {
        Ok(file) => file,
        Err(err) => {
            let path = path.display();
            let message = format!("failed to parse the epoch sync anchor file {path}: {err}");
            return Err(Error::Other(message));
        }
    };
    if file.genesis_hash != *genesis_hash {
        tracing::warn!(
            target: "sync",
            ?path,
            anchor_genesis_hash = ?file.genesis_hash,
            ?genesis_hash,
            "ignoring the epoch sync anchor file, it is from a chain with another genesis"
        );
        return Ok(None);
    }
    Ok(Some(file.anchor))
}

/// Writes the anchor to the file at `path`, replacing the one there.
///
/// The content goes to a temporary file in the same directory first and is
/// renamed into place, so a crash leaves either the old file or the new one.
pub fn save_epoch_sync_anchor(
    path: &Path,
    genesis_hash: &CryptoHash,
    anchor: &EpochSyncAnchor,
) -> io::Result<()> {
    let file = EpochSyncAnchorFile { genesis_hash: *genesis_hash, anchor: anchor.clone() };
    let content = serde_json::to_vec_pretty(&file)?;
    let Some(dir) = path.parent() else {
        let message = "the epoch sync anchor path has no parent directory";
        return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    };
    let mut temp_file = NamedTempFile::new_in(dir)?;
    temp_file.write_all(&content)?;
    temp_file.as_file().sync_all()?;
    temp_file.persist(path).map_err(|err| err.error)?;
    sync_dir(dir)
}

/// Makes the rename of the anchor file durable. Syncing the file alone does not
/// persist its directory entry on all filesystems.
#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

/// A directory cannot be opened for syncing on non-unix platforms.
#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{load_epoch_sync_anchor, save_epoch_sync_anchor};
    use near_primitives::epoch_sync::EpochSyncAnchor;
    use near_primitives::hash::CryptoHash;
    use near_primitives::types::EpochId;
    use std::fs;

    fn test_anchor(seed: &[u8]) -> EpochSyncAnchor {
        let epoch_id = EpochId(CryptoHash::hash_bytes(seed));
        let bp_hash = CryptoHash::hash_bytes(epoch_id.0.as_bytes());
        EpochSyncAnchor { epoch_id, bp_hash }
    }

    #[test]
    fn saved_anchor_is_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("anchor.json");
        let genesis_hash = CryptoHash::hash_bytes(b"genesis");
        let anchor = test_anchor(b"epoch");

        save_epoch_sync_anchor(&path, &genesis_hash, &anchor).unwrap();
        let loaded = load_epoch_sync_anchor(&path, &genesis_hash).unwrap();
        assert_eq!(loaded, Some(anchor));
    }

    #[test]
    fn missing_file_is_no_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("anchor.json");
        let genesis_hash = CryptoHash::hash_bytes(b"genesis");

        let loaded = load_epoch_sync_anchor(&path, &genesis_hash).unwrap();
        assert_eq!(loaded, None);
    }

    #[test]
    fn save_replaces_the_previous_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("anchor.json");
        let genesis_hash = CryptoHash::hash_bytes(b"genesis");
        let old_anchor = test_anchor(b"old epoch");
        let new_anchor = test_anchor(b"new epoch");

        save_epoch_sync_anchor(&path, &genesis_hash, &old_anchor).unwrap();
        save_epoch_sync_anchor(&path, &genesis_hash, &new_anchor).unwrap();
        let loaded = load_epoch_sync_anchor(&path, &genesis_hash).unwrap();
        assert_eq!(loaded, Some(new_anchor));
    }

    /// A home directory reused for another network must not hold the new
    /// network to the old one's block producers.
    #[test]
    fn anchor_of_another_genesis_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("anchor.json");
        let genesis_hash = CryptoHash::hash_bytes(b"genesis");
        let other_genesis_hash = CryptoHash::hash_bytes(b"other genesis");
        let anchor = test_anchor(b"epoch");

        save_epoch_sync_anchor(&path, &genesis_hash, &anchor).unwrap();
        let loaded = load_epoch_sync_anchor(&path, &other_genesis_hash).unwrap();
        assert_eq!(loaded, None);
    }

    #[test]
    fn corrupt_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("anchor.json");
        let genesis_hash = CryptoHash::hash_bytes(b"genesis");

        fs::write(&path, b"not an anchor").unwrap();
        let result = load_epoch_sync_anchor(&path, &genesis_hash);
        let message = result.unwrap_err().to_string();
        assert!(message.contains("failed to parse"), "unexpected message: {message}");
    }
}
