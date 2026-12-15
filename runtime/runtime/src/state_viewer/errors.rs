use near_crypto::PublicKeyOrHandle;
use near_primitives::action::GlobalContractIdentifier;
use near_primitives::errors::{ActionsValidationError, RuntimeError};
use near_primitives::types::AccountId;

#[derive(thiserror::Error, Debug)]
pub enum ViewAccountError {
    #[error("Account ID \"{requested_account_id}\" is invalid")]
    InvalidAccountId { requested_account_id: near_primitives::types::AccountId },
    #[error("Account ID #{requested_account_id} does not exist")]
    AccountDoesNotExist { requested_account_id: near_primitives::types::AccountId },
    #[error("Internal error: #{error_message}")]
    InternalError { error_message: String },
}

#[derive(thiserror::Error, Debug)]
pub enum ViewContractCodeError {
    #[error("Account ID \"{requested_account_id}\" is invalid")]
    InvalidAccountId { requested_account_id: near_primitives::types::AccountId },
    #[error("Account ID #{requested_account_id} does not exist")]
    AccountDoesNotExist { requested_account_id: near_primitives::types::AccountId },
    #[error("account {requested_account_id} exists but is not initialized")]
    UninitializedAccount { requested_account_id: AccountId },
    #[error("Contract code for contract ID #{contract_account_id} does not exist")]
    NoContractCode { contract_account_id: near_primitives::types::AccountId },
    #[error("Internal error: #{error_message}")]
    InternalError { error_message: String },
    #[error("Contract code for global contract ID {identifier:?} does not exist")]
    NoGlobalContractCode { identifier: near_primitives::action::GlobalContractIdentifier },
}

#[derive(thiserror::Error, Debug)]
pub enum ViewAccessKeyError {
    #[error("Account ID \"{requested_account_id}\" is invalid")]
    InvalidAccountId { requested_account_id: near_primitives::types::AccountId },
    #[error("Account ID #{requested_account_id} does not exist")]
    AccountDoesNotExist { requested_account_id: near_primitives::types::AccountId },
    #[error("account {requested_account_id} exists but is not initialized")]
    UninitializedAccount { requested_account_id: AccountId },
    #[error("Access key for public key #{public_key} does not exist")]
    AccessKeyDoesNotExist { public_key: PublicKeyOrHandle },
    #[error(
        "Account {requested_account_id} has more than {limit} access keys; use a paginated view_access_key_list request"
    )]
    TooManyAccessKeys { requested_account_id: near_primitives::types::AccountId, limit: u32 },
    #[error("Internal error: #{error_message}")]
    InternalError { error_message: String },
}

#[derive(thiserror::Error, Debug)]
pub enum ViewGasKeyNoncesError {
    #[error("Account ID \"{requested_account_id}\" is invalid")]
    InvalidAccountId { requested_account_id: near_primitives::types::AccountId },
    #[error("Account ID #{requested_account_id} does not exist")]
    AccountDoesNotExist { requested_account_id: near_primitives::types::AccountId },
    #[error("account {requested_account_id} exists but is not initialized")]
    UninitializedAccount { requested_account_id: AccountId },
    #[error("Gas key for public key #{public_key} does not exist")]
    GasKeyDoesNotExist { public_key: PublicKeyOrHandle },
    #[error("Internal error: #{error_message}")]
    InternalError { error_message: String },
}

#[derive(thiserror::Error, Debug)]
pub enum ViewStateError {
    #[error("Account ID \"{requested_account_id}\" is invalid")]
    InvalidAccountId { requested_account_id: near_primitives::types::AccountId },
    #[error("Account {requested_account_id} does not exist")]
    AccountDoesNotExist { requested_account_id: near_primitives::types::AccountId },
    #[error("account {requested_account_id} exists but is not initialized")]
    UninitializedAccount { requested_account_id: AccountId },
    #[error("The state of {requested_account_id} is too large")]
    AccountStateTooLarge { requested_account_id: near_primitives::types::AccountId },
    #[error("include_proof is not supported with paginated view_state")]
    ProofUnsupportedWithPagination,
    #[error("after_key must start with prefix")]
    AfterKeyOutsidePrefix,
    #[error("Internal error: #{error_message}")]
    InternalError { error_message: String },
}

#[derive(thiserror::Error, Debug)]
pub enum CallFunctionError {
    #[error("Account ID \"{requested_account_id}\" is invalid")]
    InvalidAccountId { requested_account_id: near_primitives::types::AccountId },
    #[error("Account ID #{requested_account_id} does not exist")]
    AccountDoesNotExist { requested_account_id: near_primitives::types::AccountId },
    #[error("account {requested_account_id} exists but is not initialized")]
    UninitializedAccount { requested_account_id: AccountId },
    #[error("invalid state init: {error}")]
    InvalidStateInit { error: Box<ActionsValidationError> },
    #[error("global contract code {identifier:?} does not exist")]
    NoGlobalContractCode { identifier: GlobalContractIdentifier },
    #[error("Internal error: #{error_message}")]
    InternalError { error_message: String },
    #[error("VM error occurred: #{error_message}")]
    VMError { error: near_primitives::errors::FunctionCallError, error_message: String },
}

impl From<ViewAccountError> for ViewContractCodeError {
    fn from(view_account_error: ViewAccountError) -> Self {
        match view_account_error {
            ViewAccountError::InvalidAccountId { requested_account_id } => {
                Self::AccountDoesNotExist { requested_account_id }
            }
            ViewAccountError::AccountDoesNotExist { requested_account_id } => {
                Self::AccountDoesNotExist { requested_account_id }
            }
            ViewAccountError::InternalError { error_message } => {
                Self::InternalError { error_message }
            }
        }
    }
}

impl From<near_primitives::errors::StorageError> for ViewAccountError {
    fn from(storage_error: near_primitives::errors::StorageError) -> Self {
        Self::InternalError { error_message: storage_error.to_string() }
    }
}

impl From<near_primitives::errors::StorageError> for ViewContractCodeError {
    fn from(storage_error: near_primitives::errors::StorageError) -> Self {
        Self::InternalError { error_message: storage_error.to_string() }
    }
}

impl From<near_primitives::errors::StorageError> for ViewAccessKeyError {
    fn from(storage_error: near_primitives::errors::StorageError) -> Self {
        Self::InternalError { error_message: storage_error.to_string() }
    }
}

impl From<near_primitives::errors::StorageError> for ViewGasKeyNoncesError {
    fn from(storage_error: near_primitives::errors::StorageError) -> Self {
        Self::InternalError { error_message: storage_error.to_string() }
    }
}

impl From<near_primitives::errors::StorageError> for ViewStateError {
    fn from(storage_error: near_primitives::errors::StorageError) -> Self {
        Self::InternalError { error_message: storage_error.to_string() }
    }
}

impl From<near_primitives::errors::StorageError> for CallFunctionError {
    fn from(storage_error: near_primitives::errors::StorageError) -> Self {
        Self::InternalError { error_message: storage_error.to_string() }
    }
}

impl From<RuntimeError> for CallFunctionError {
    fn from(runtime_error: RuntimeError) -> Self {
        Self::InternalError { error_message: runtime_error.to_string() }
    }
}
