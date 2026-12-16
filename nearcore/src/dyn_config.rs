use crate::config::Config;
use near_chain_configs::{UpdatableClientConfig, default_ecc_time_share};
use near_dyn_configs::{UpdatableConfigLoaderError, UpdatableConfigs, UpdatableValidatorSigner};
use near_o11y::log_config::LogConfig;
use near_primitives::validator_signer::ValidatorSigner;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const LOG_CONFIG_FILENAME: &str = "log_config.json";

/// This function gets called at the startup and each time a config needs to be reloaded.
pub fn read_updatable_configs(
    home_dir: &Path,
) -> Result<UpdatableConfigs, UpdatableConfigLoaderError> {
    let mut errs = vec![];
    let log_config = match read_log_config(home_dir) {
        Ok(config) => config,
        Err(err) => {
            errs.push(err);
            None
        }
    };
    let config = match Config::from_file(&home_dir.join(crate::config::CONFIG_FILENAME)) {
        Ok(config) => Some(config),
        Err(err) => {
            errs.push(UpdatableConfigLoaderError::ConfigFileError {
                file: PathBuf::from(crate::config::CONFIG_FILENAME),
                err: err.into(),
            });
            None
        }
    };
    let updatable_client_config = config.as_ref().map(get_updatable_client_config);

    let validator_signer = if let Some(config) = config {
        match read_validator_key(home_dir, &config) {
            Ok(validator_key) => UpdatableValidatorSigner::MaybeKey(validator_key),
            Err(err) => {
                errs.push(err);
                UpdatableValidatorSigner::KeyExistenceNotDetermined
            }
        }
    } else {
        UpdatableValidatorSigner::KeyExistenceNotDetermined
    };

    if errs.is_empty() {
        crate::metrics::CONFIG_CORRECT.set(1);
        Ok(UpdatableConfigs {
            log_config,
            client_config: updatable_client_config,
            validator_signer,
        })
    } else {
        tracing::warn!(target: "neard", ?errs, "dynamically updatable configs are not valid, please fix this asap otherwise the node will be unable to restart");
        crate::metrics::CONFIG_CORRECT.set(0);
        Err(UpdatableConfigLoaderError::Errors(errs))
    }
}

pub fn get_updatable_client_config(config: &Config) -> UpdatableClientConfig {
    // All fields that can be updated while the node is running should be explicitly set here.
    // Keep this list in-sync with `core/dyn-configs/README.md`.
    UpdatableClientConfig {
        expected_shutdown: config.expected_shutdown,
        resharding_config: config.resharding_config,
        produce_chunk_add_transactions_time_limit: config.produce_chunk_add_transactions_time_limit,
        ecc_time_share: config.ecc_time_share.unwrap_or_else(default_ecc_time_share),
        block_production_tracking_delay: config.consensus.block_production_tracking_delay,
        min_block_production_delay: config.consensus.min_block_production_delay,
        max_block_production_delay: config.consensus.max_block_production_delay,
        max_block_wait_delay: config.consensus.max_block_wait_delay,
        chunk_wait_mult: config.consensus.chunk_wait_mult,
        doomslug_step_period: config.consensus.doomslug_step_period,
    }
}

fn read_log_config(home_dir: &Path) -> Result<Option<LogConfig>, UpdatableConfigLoaderError> {
    read_json_config::<LogConfig>(&home_dir.join(LOG_CONFIG_FILENAME))
}

// the file can be JSON with comments
fn read_json_config<T>(path: &Path) -> Result<Option<T>, UpdatableConfigLoaderError>
where
    for<'a> T: Deserialize<'a> + std::fmt::Debug,
{
    match std::fs::read_to_string(path) {
        Ok(config_str) => match near_config_utils::strip_comments_from_json_str(&config_str) {
            Ok(config_str_without_comments) => {
                match serde_json::from_str::<T>(&config_str_without_comments) {
                    Ok(config) => {
                        tracing::info!(target: "neard", ?config, ?path, "changing the config");
                        Ok(Some(config))
                    }
                    Err(err) => {
                        Err(UpdatableConfigLoaderError::Parse { file: path.to_path_buf(), err })
                    }
                }
            }
            Err(err) => {
                Err(UpdatableConfigLoaderError::OpenAndRead { file: path.to_path_buf(), err })
            }
        },
        Err(err) => match err.kind() {
            std::io::ErrorKind::NotFound => {
                tracing::info!(
                    target: "neard",
                    path = %path.display(),
                    "config file does not exist → resetting to defaults"
                );
                Ok(None)
            }
            _ => Err(UpdatableConfigLoaderError::OpenAndRead { file: path.to_path_buf(), err }),
        },
    }
}

fn read_validator_key(
    home_dir: &Path,
    config: &Config,
) -> Result<Option<Arc<ValidatorSigner>>, UpdatableConfigLoaderError> {
    let validator_file: PathBuf = home_dir.join(&config.validator_key_file);
    let pq_key_file: PathBuf = home_dir.join(&config.validator_pq_key_file);
    match crate::config::load_validator_key(&validator_file, &pq_key_file) {
        Ok(Some(validator_signer)) => {
            tracing::info!(target: "neard", validator_file = %validator_file.display(), "hot loading validator key");
            Ok(Some(validator_signer))
        }
        Ok(None) => {
            tracing::info!(target: "neard", validator_file = %validator_file.display(), "no validator key");
            Ok(None)
        }
        Err(err) => {
            Err(UpdatableConfigLoaderError::ValidatorKeyFileError { file: validator_file, err })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::read_updatable_configs;
    use crate::config::{CONFIG_FILENAME, Config, VALIDATOR_KEY_FILE, VALIDATOR_PQ_KEY_FILE};
    use near_crypto::{InMemorySigner, KeyType};
    use near_dyn_configs::UpdatableValidatorSigner;
    use near_primitives::validator_signer::ValidatorSigner;
    use std::path::Path;
    use std::sync::Arc;

    fn read_validator_signer(home_dir: &Path) -> Option<Arc<ValidatorSigner>> {
        let configs = read_updatable_configs(home_dir).unwrap();
        let UpdatableValidatorSigner::MaybeKey(validator_signer) = configs.validator_signer else {
            panic!("the validator key file exists, so its state is determined");
        };
        validator_signer
    }

    /// A reload applies whatever the ML-DSA key file holds, and a bad file does not cancel it.
    #[test]
    fn test_reload_with_pq_key_file() {
        let home_dir = tempfile::tempdir().unwrap();
        let home_dir = home_dir.path();
        Config::default().write_to_file(&home_dir.join(CONFIG_FILENAME)).unwrap();
        let account_id = "validator.near".parse().unwrap();
        InMemorySigner::from_seed(account_id, KeyType::ED25519, "validator")
            .write_to_file(&home_dir.join(VALIDATOR_KEY_FILE))
            .unwrap();
        let pq_key_file = home_dir.join(VALIDATOR_PQ_KEY_FILE);

        let signer = read_validator_signer(home_dir).unwrap();
        assert_eq!(signer.pq_public_key(), None);

        std::fs::write(&pq_key_file, "not a key file").unwrap();
        let signer = read_validator_signer(home_dir).unwrap();
        assert_eq!(signer.pq_public_key(), None);

        let pq_signer =
            InMemorySigner::from_seed("validator.near".parse().unwrap(), KeyType::MLDSA65, "pq");
        pq_signer.write_to_file(&pq_key_file).unwrap();
        let signer = read_validator_signer(home_dir).unwrap();
        assert_eq!(signer.pq_public_key(), Some(pq_signer.public_key()));

        std::fs::remove_file(&pq_key_file).unwrap();
        let signer = read_validator_signer(home_dir).unwrap();
        assert_eq!(signer.pq_public_key(), None);
    }
}
