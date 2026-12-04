use near_primitives::receipt::{
    ActionReceiptV3, CreationProtocolVersion, Receipt, ReceiptEnum, ReceiptV0,
    VersionedActionReceipt,
};
use near_primitives::version::PROTOCOL_VERSION;

/// Takes an action receipt of any version and converts it to the latest version, created at
/// `PROTOCOL_VERSION`.
pub fn action_receipt_v1_to_latest(input: &Receipt) -> Receipt {
    let versioned = match input.receipt() {
        ReceiptEnum::Action(action_receipt) => VersionedActionReceipt::from(action_receipt),
        ReceiptEnum::ActionV2(action_receipt_v2) => VersionedActionReceipt::from(action_receipt_v2),
        ReceiptEnum::ActionV3(action_receipt_v3) => VersionedActionReceipt::from(action_receipt_v3),
        _ => panic!("must be action receipt"),
    };

    let action_receipt = ReceiptEnum::ActionV3(ActionReceiptV3 {
        signer_id: versioned.signer_id().clone(),
        refund_to: versioned.refund_to().clone(),
        authorization_context: versioned.authorization_context().into_owned(),
        gas_price: versioned.gas_price(),
        creation_protocol_version: CreationProtocolVersion(PROTOCOL_VERSION),
        output_data_receivers: versioned.output_data_receivers().to_vec(),
        input_data_ids: versioned.input_data_ids().to_vec(),
        actions: versioned.actions().to_vec(),
    });

    Receipt::V0(ReceiptV0 {
        predecessor_id: input.predecessor_id().clone(),
        receiver_id: input.receiver_id().clone(),
        receipt_id: *input.receipt_id(),
        receipt: action_receipt,
    })
}
