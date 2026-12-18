//! A tx mined while the initial sync is fetching the output it spends must not
//! break the sync, or cost the tx's children.
//!
//! The initial sync reads the spent outputs of mempool txs from bitcoind's UTXO
//! set. Once the spending tx is mined, its spent output is no longer there.
//!
//! Made deterministic by holding the fetch open while the block is mined.

use std::time::Duration;

use crate::{
    setup::{Directories, RegtestNode, TestSetup},
    stalling_client::StallingClient,
    util::{
        BinPaths, generate_block, submit_child_of, submit_tx,
        wait_for_mempool_pred,
    },
};

const TIMEOUT: Duration = Duration::from_secs(20);

pub async fn test_tx_mined_during_spent_output_fetch(
    bin_paths: BinPaths,
    directories: Directories,
) -> anyhow::Result<()> {
    let node = RegtestNode::new(&bin_paths, directories).await?;
    let rpc = node.rpc_client.clone();
    let mining_address = node.mining_address.clone();

    let parent = submit_tx(&rpc, 50_000).await?;
    let child = submit_child_of(&rpc, parent, 5_000).await?;
    wait_for_mempool_pred(
        &rpc,
        Duration::from_secs(5),
        |t| t.contains(&parent) && t.contains(&child),
        "parent and child in bitcoind mempool",
    )
    .await?;

    let stalling = StallingClient::for_method(rpc.clone(), "gettxout");
    stalling.arm_batch();
    let mine_parent_during_fetch = async {
        tokio::time::timeout(TIMEOUT, stalling.wait_until_stalled())
            .await
            .map_err(|_| {
                anyhow::anyhow!("initial sync never fetched a spent output")
            })?;
        let block_hash =
            generate_block(&rpc, &mining_address, &[parent]).await?;
        stalling.release();
        anyhow::Ok(block_hash)
    };
    let start = async {
        tokio::time::timeout(
            2 * TIMEOUT,
            TestSetup::start_with_client(node, stalling.clone()),
        )
        .await
        .map_err(|_| anyhow::anyhow!("initial sync did not finish"))?
    };
    let (setup, block_hash) =
        tokio::try_join!(start, mine_parent_during_fetch)?;

    setup.wait_for_local_tip(block_hash, TIMEOUT).await?;
    setup
        .wait_for_local_mempool(
            TIMEOUT,
            |t| t.contains(&child) && !t.contains(&parent),
            "only the child of the mined tx in the local mempool",
        )
        .await?;

    // The sync task still applies actions
    let probe = submit_child_of(&rpc, child, 5_000).await?;
    setup
        .wait_for_local_mempool(
            TIMEOUT,
            |t| t.contains(&probe) && t.contains(&child),
            "probe tx in the local mempool",
        )
        .await?;
    setup
        .task_errors
        .ensure_empty("tx mined during spent output fetch")
}
