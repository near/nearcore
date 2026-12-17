use crate::recv_permit::RecvMessagePermit;
use near_async::messaging::Sender;
use near_async::{MultiSend, MultiSenderFrom};
use near_primitives::spice::data_request::SpiceDataRequest;
use near_primitives::spice::partial_data::SpicePartialData;
use near_primitives::stateless_validation::contract_distribution::{
    SpiceChunkContractAccesses, SpiceContractCodeRequest, SpiceContractCodeResponse,
};

#[derive(Debug)]
pub struct SpiceIncomingPartialData {
    pub data: SpicePartialData,
    pub recv_permit: RecvMessagePermit,
}

#[derive(Debug)]
pub struct SpiceDataRequestMessage {
    pub request: SpiceDataRequest,
    pub recv_permit: RecvMessagePermit,
}

#[derive(Debug)]
pub struct SpiceChunkContractAccessesMessage(pub SpiceChunkContractAccesses, pub RecvMessagePermit);

#[derive(Debug)]
pub struct SpiceContractCodeRequestMessage(pub SpiceContractCodeRequest, pub RecvMessagePermit);

#[derive(Debug)]
pub struct SpiceContractCodeResponseMessage(pub SpiceContractCodeResponse, pub RecvMessagePermit);

#[derive(Clone, MultiSend, MultiSenderFrom)]
pub struct SpiceDataDistributorSenderForNetwork {
    pub incoming: Sender<SpiceIncomingPartialData>,
    pub request: Sender<SpiceDataRequestMessage>,
    pub contract_accesses: Sender<SpiceChunkContractAccessesMessage>,
    pub contract_code_request: Sender<SpiceContractCodeRequestMessage>,
    pub contract_code_response: Sender<SpiceContractCodeResponseMessage>,
}
