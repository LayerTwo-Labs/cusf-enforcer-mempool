//! A block producer that adds more sigops than it reserved gets an error, never
//! a template for an invalid block.

use bitcoin::{
    Network, Transaction, absolute::LockTime, constants::MAX_BLOCK_SIGOPS_COST,
    transaction::Version,
};
use bitcoin_jsonrpsee::{MainClient, client::BlockTemplateRequest};
use cusf_enforcer_mempool::server::{
    BLOCK_RESERVED_SIGOP_COST, RpcServer as _, Server,
};

use crate::{mock_enforcer::MockEnforcer, setup::TestSetup};

pub async fn test_gbt_suffix_tx_sigops(setup: TestSetup) -> anyhow::Result<()> {
    let TestSetup {
        node,
        mempool_sync,
        enforcer,
        task_errors,
    } = setup;
    let sample_block_template = MainClient::get_block_template(
        &node.rpc_client,
        BlockTemplateRequest::default(),
    )
    .await?;
    let server = Server::<MockEnforcer, _>::new(
        node.mining_address.script_pubkey(),
        mempool_sync,
        Network::Regtest,
        node.rpc_client.get_network_info().await?,
        node.rpc_client.clone(),
        None,
        sample_block_template,
    )?;
    let suffix_tx = Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: Vec::new(),
        output: Vec::new(),
    };
    // The coinbase tx of a template has no sigops. Without one, the reserve is
    // left for it.
    for (coinbasetxn, limit) in [
        (true, MAX_BLOCK_SIGOPS_COST as u64),
        (
            false,
            MAX_BLOCK_SIGOPS_COST as u64 - BLOCK_RESERVED_SIGOP_COST,
        ),
    ] {
        for (sigop_cost, fits) in [(limit, true), (limit + 1, false)] {
            enforcer.set_unreserved_suffix_tx(suffix_tx.clone(), sigop_cost);
            let mut request = BlockTemplateRequest::default();
            if coinbasetxn {
                request.capabilities.insert("coinbasetxn".to_owned());
            }
            let res = server.get_block_template(request).await;
            anyhow::ensure!(
                res.is_ok() == fits,
                "sigop cost {sigop_cost}, coinbasetxn: {coinbasetxn}: {res:?}"
            );
        }
    }
    task_errors.ensure_empty("gbt suffix tx sigops")
}
