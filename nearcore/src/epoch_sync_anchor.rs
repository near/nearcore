//! Where the epoch sync anchor file of a node is.

use anyhow::Context;
use std::path::{Path, PathBuf};

/// The name of the epoch sync anchor file when the config sets no path for it.
/// It is in the home directory.
pub const EPOCH_SYNC_ANCHOR_FILE_NAME: &str = "epoch_sync_anchor.json";

/// The name of the hot store directory when the config sets no path for it.
const DEFAULT_STORE_DIR_NAME: &str = "data";

/// Resolves the path of the epoch sync anchor file.
///
/// `anchor_path` and `store_path` are the paths from the config, both relative
/// to `home_dir`. Without `anchor_path` the file is
/// [`EPOCH_SYNC_ANCHOR_FILE_NAME`] in `home_dir`.
///
/// A data reset deletes the hot store directory and the anchor has to outlive
/// it, so a path inside that directory is an error. So is a path in a directory
/// that does not exist, since the anchor could not be saved there.
pub fn resolve_epoch_sync_anchor_path(
    home_dir: &Path,
    anchor_path: Option<&Path>,
    store_path: Option<&Path>,
) -> anyhow::Result<PathBuf> {
    let anchor_path = anchor_path.unwrap_or_else(|| Path::new(EPOCH_SYNC_ANCHOR_FILE_NAME));
    let anchor_path = home_dir.join(anchor_path);
    let Some(anchor_file_name) = anchor_path.file_name() else {
        anyhow::bail!("epoch sync anchor path {} has no file name", anchor_path.display());
    };
    let Some(anchor_dir) = anchor_path.parent() else {
        anyhow::bail!("epoch sync anchor path {} has no parent directory", anchor_path.display());
    };
    // Symlinks and `..` are resolved before the paths are compared, so that
    // neither can hide that the file is in the store directory.
    let anchor_dir = anchor_dir.canonicalize().with_context(|| {
        format!("the directory of the epoch sync anchor file {} is missing", anchor_path.display())
    })?;
    let anchor_path = anchor_dir.join(anchor_file_name);

    let store_path = store_path.unwrap_or_else(|| Path::new(DEFAULT_STORE_DIR_NAME));
    let store_path = home_dir.join(store_path);
    // The store directory does not exist before the first start. The anchor
    // directory does, so the file is not inside the store directory then.
    if let Ok(store_path) = store_path.canonicalize() {
        if anchor_path.starts_with(&store_path) {
            anyhow::bail!(
                "epoch sync anchor file {} is inside the store directory {}, which a data reset \
                 deletes; set `epoch_sync.anchor_path` to a path outside of it",
                anchor_path.display(),
                store_path.display(),
            );
        }
    }
    Ok(anchor_path)
}

#[cfg(test)]
mod tests {
    use super::{EPOCH_SYNC_ANCHOR_FILE_NAME, resolve_epoch_sync_anchor_path};
    use std::fs;
    use std::path::Path;

    #[test]
    fn default_path_is_in_the_home_dir() {
        let home_dir = tempfile::tempdir().unwrap();
        let home_dir = home_dir.path().canonicalize().unwrap();
        fs::create_dir(home_dir.join("data")).unwrap();

        let anchor_path = resolve_epoch_sync_anchor_path(&home_dir, None, None).unwrap();
        assert_eq!(anchor_path, home_dir.join(EPOCH_SYNC_ANCHOR_FILE_NAME));
    }

    #[test]
    fn relative_path_is_relative_to_the_home_dir() {
        let home_dir = tempfile::tempdir().unwrap();
        let home_dir = home_dir.path().canonicalize().unwrap();
        fs::create_dir(home_dir.join("anchors")).unwrap();

        let configured_path = Path::new("anchors/anchor.json");
        let anchor_path =
            resolve_epoch_sync_anchor_path(&home_dir, Some(configured_path), None).unwrap();
        assert_eq!(anchor_path, home_dir.join("anchors").join("anchor.json"));
    }

    #[test]
    fn absolute_path_is_kept() {
        let home_dir = tempfile::tempdir().unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let other_dir = other_dir.path().canonicalize().unwrap();

        let configured_path = other_dir.join("anchor.json");
        let anchor_path =
            resolve_epoch_sync_anchor_path(home_dir.path(), Some(&configured_path), None).unwrap();
        assert_eq!(anchor_path, configured_path);
    }

    #[test]
    fn path_inside_the_store_dir_is_rejected() {
        let home_dir = tempfile::tempdir().unwrap();
        fs::create_dir(home_dir.path().join("data")).unwrap();

        let configured_path = Path::new("data/anchor.json");
        let result = resolve_epoch_sync_anchor_path(home_dir.path(), Some(configured_path), None);
        let message = result.unwrap_err().to_string();
        assert!(message.contains("inside the store directory"), "unexpected message: {message}");
    }

    #[test]
    fn path_inside_a_configured_store_dir_is_rejected() {
        let home_dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(home_dir.path().join("hot/nested")).unwrap();

        let configured_path = Path::new("hot/nested/anchor.json");
        let store_path = Path::new("hot");
        let result = resolve_epoch_sync_anchor_path(
            home_dir.path(),
            Some(configured_path),
            Some(store_path),
        );
        let message = result.unwrap_err().to_string();
        assert!(message.contains("inside the store directory"), "unexpected message: {message}");
    }

    /// `..` must not hide that the file ends up in the store directory.
    #[test]
    fn path_into_the_store_dir_through_parent_dir_is_rejected() {
        let home_dir = tempfile::tempdir().unwrap();
        fs::create_dir(home_dir.path().join("data")).unwrap();
        fs::create_dir(home_dir.path().join("other")).unwrap();

        let configured_path = Path::new("other/../data/anchor.json");
        let result = resolve_epoch_sync_anchor_path(home_dir.path(), Some(configured_path), None);
        let message = result.unwrap_err().to_string();
        assert!(message.contains("inside the store directory"), "unexpected message: {message}");
    }

    #[test]
    fn path_in_a_missing_dir_is_rejected() {
        let home_dir = tempfile::tempdir().unwrap();

        let configured_path = Path::new("missing/anchor.json");
        let result = resolve_epoch_sync_anchor_path(home_dir.path(), Some(configured_path), None);
        let message = format!("{:#}", result.unwrap_err());
        assert!(message.contains("is missing"), "unexpected message: {message}");
    }
}
