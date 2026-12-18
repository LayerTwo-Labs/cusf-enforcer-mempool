//! A reorg puts a chain of txs back into the mempool underneath a child that
//! never left. The child's ancestor stats must include the whole chain, not
//! only its direct parent.

use std::time::Duration;

use bitcoin_jsonrpsee::MainClient as _;

use crate::{
    setup::{TestSetup, local_block_template},
    util::{generate_block, submit_child_of, wait_for_mempool_pred},
};

const TIMEOUT: Duration = Duration::from_secs(10);
const FEE_SAT: u64 = 5_000;

pub async fn test_reorg_reinserts_chain_under_child(
    setup: TestSetup,
) -> anyhow::Result<()> {
    let rpc = &setup.node.rpc_client;
    let grandparent = setup.submit_and_wait(2_000_000).await?;
    let parent = submit_child_of(rpc, grandparent, FEE_SAT).await?;
    let child = submit_child_of(rpc, parent, FEE_SAT).await?;
    let package = [grandparent, parent, child];
    setup
        .wait_for_local_mempool(
            TIMEOUT,
            |t| package.iter().all(|txid| t.contains(txid)),
            "package in local mempool",
        )
        .await?;

    let block =
        generate_block(rpc, &setup.node.mining_address, &[grandparent, parent])
            .await?;
    setup.wait_for_local_tip(block, TIMEOUT).await?;
    rpc.invalidate_block(block).await?;
    wait_for_mempool_pred(
        rpc,
        TIMEOUT,
        |t| package.iter().all(|txid| t.contains(txid)),
        "package back in bitcoind mempool",
    )
    .await?;
    setup
        .wait_for_local_mempool(
            TIMEOUT,
            |t| package.iter().all(|txid| t.contains(txid)),
            "package back in local mempool",
        )
        .await?;

    let sigop_cost: u64 = local_block_template(&setup.mempool_sync)
        .await?
        .iter()
        .filter_map(|tx| tx.sigops)
        .sum();
    // One short of the whole package leaves out the child, and nothing else
    for (limit, expected) in
        [(sigop_cost, &package[..]), (sigop_cost - 1, &package[..2])]
    {
        let template = setup
            .mempool_sync
            .with(|mempool, _| {
                Box::pin(async move { mempool.propose_txs(None, limit) })
            })
            .await
            .ok_or_else(|| anyhow::anyhow!("sync task is not running"))??;
        let txids: Vec<_> = template.iter().map(|tx| tx.txid).collect();
        anyhow::ensure!(
            txids == expected,
            "with a sigop cost limit of {limit}, expected {expected:?}, got \
             {txids:?}"
        );
    }
    setup.task_errors.ensure_empty("chain under child")
}
