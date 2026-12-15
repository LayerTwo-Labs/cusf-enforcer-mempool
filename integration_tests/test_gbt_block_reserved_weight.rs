//! A GBT template built from a mempool holding more than a block's worth of
//! txs must leave the block reserved weight unused, for the block header, the
//! txs array length, and the miner's coinbase tx.
//!
//! The mempool is filled with a few large txs, which get selected first, and
//! many small low-fee txs, which top the template up to within one small tx
//! of the limit. Without the reserve, such a template leaves a miner with
//! less room than its coinbase tx needs, and the block is refused as
//! `bad-blk-weight`.

use std::{collections::HashSet, net::SocketAddr, time::Duration};

use bitcoin::{Network, OutPoint, Txid, Weight};
use bitcoin_jsonrpsee::{
    MainClient,
    client::BlockTemplateRequest,
    jsonrpsee::{self, core::client::ClientT as _, rpc_params},
};
use cusf_enforcer_mempool::{
    cusf_enforcer::DefaultEnforcer,
    server::{DEFAULT_BLOCK_RESERVED_WEIGHT, RpcServer as _, Server},
};

use crate::{
    setup::{
        Directories, RegtestNode, start_mempool_sync, wait_for_local_mempool,
    },
    test_gbt_long_poll::get_template,
    util::{
        BinPaths, RpcClient, get_new_address, spend_output, wallet_outputs_of,
    },
};

/// Together these exceed the block weight limit, so that a template cannot
/// hold all of them. Each is ~360,000 WU, below the 101 kvB ancestor size
/// limit.
const LARGE_TXS: usize = 12;
const LARGE_TX_DATA_BYTES: usize = 90_000;
const LARGE_TX_INPUT_SAT: u64 = 10_000_000;
/// Pays a higher fee rate than the small txs, so large txs are selected first
const LARGE_TX_FEE_SAT: u64 = 2_000_000;

/// More than enough to fill the weight that is left once no further large tx
/// fits. Each is well under `SMALL_TX_MAX_WEIGHT`.
const SMALL_TXS: usize = 120;
const SMALL_TX_INPUT_SAT: u64 = 100_000;
const SMALL_TX_FEE_SAT: u64 = 500;
const SMALL_TX_MAX_WEIGHT: Weight = Weight::from_wu(1_000);

fn sat_to_btc(sat: u64) -> String {
    format!("{:.8}", sat as f64 / 100_000_000.0)
}

/// Spend `outpoint` in a tx with a `LARGE_TX_DATA_BYTES` data output.
/// Relies on bitcoind running with `-acceptnonstdtxn`.
async fn submit_large_tx(
    rpc: &RpcClient,
    outpoint: OutPoint,
) -> anyhow::Result<Txid> {
    let dest = get_new_address(rpc).await?;
    let inputs = serde_json::json!([{
        "txid": outpoint.txid.to_string(),
        "vout": outpoint.vout,
    }]);
    let outputs = serde_json::json!([
        { dest.to_string(): sat_to_btc(LARGE_TX_INPUT_SAT - LARGE_TX_FEE_SAT) },
        { "data": "00".repeat(LARGE_TX_DATA_BYTES) },
    ]);
    let raw: String = rpc
        .request("createrawtransaction", rpc_params![inputs, outputs])
        .await?;
    #[derive(serde::Deserialize)]
    struct Signed {
        hex: String,
        complete: bool,
    }
    let signed: Signed = rpc
        .request("signrawtransactionwithwallet", rpc_params![raw])
        .await?;
    anyhow::ensure!(signed.complete, "could not sign spend of {outpoint}");
    let txid: String = rpc
        .request("sendrawtransaction", rpc_params![signed.hex])
        .await?;
    Ok(txid.parse()?)
}

pub async fn test_gbt_block_reserved_weight(
    bin_paths: BinPaths,
    directories: Directories,
) -> anyhow::Result<()> {
    let node = RegtestNode::new(&bin_paths, directories).await?;
    let rpc = &node.rpc_client;

    // Confirm one output to spend for each mempool tx, since unconfirmed
    // chains are limited in size.
    let fan_out_txid: Txid = {
        let mut amounts = serde_json::Map::new();
        for idx in 0..LARGE_TXS + SMALL_TXS {
            let amount_sat = if idx < LARGE_TXS {
                LARGE_TX_INPUT_SAT
            } else {
                SMALL_TX_INPUT_SAT
            };
            amounts.insert(
                get_new_address(rpc).await?.to_string(),
                sat_to_btc(amount_sat).into(),
            );
        }
        let txid: String =
            rpc.request("sendmany", rpc_params!["", amounts]).await?;
        txid.parse()?
    };
    rpc.generate_to_address(1, &node.mining_address.clone().into_unchecked())
        .await?;

    let mut mempool_txids = HashSet::new();
    for (outpoint, value_sat) in wallet_outputs_of(rpc, fan_out_txid).await? {
        let txid = if value_sat == LARGE_TX_INPUT_SAT {
            submit_large_tx(rpc, outpoint).await?
        } else if value_sat == SMALL_TX_INPUT_SAT {
            spend_output(rpc, outpoint, value_sat, SMALL_TX_FEE_SAT).await?
        } else {
            // Change
            continue;
        };
        mempool_txids.insert(txid);
    }
    anyhow::ensure!(
        mempool_txids.len() == LARGE_TXS + SMALL_TXS,
        "expected {} mempool txs, submitted {}",
        LARGE_TXS + SMALL_TXS,
        mempool_txids.len()
    );

    let (mempool_sync, task_errors) =
        start_mempool_sync(&node, DefaultEnforcer, None).await?;
    // `local_mempool_txids` is a full-block template, so it never holds all
    // of the txs. Any of the small txs being present shows the sync is done,
    // since they are selected last.
    wait_for_local_mempool(
        &mempool_sync,
        &task_errors,
        Duration::from_secs(60),
        |local| local.len() > LARGE_TXS,
        "local mempool holds more than a block's worth of txs",
    )
    .await?;

    let network_info = rpc.get_network_info().await?;
    let sample_block_template =
        MainClient::get_block_template(rpc, BlockTemplateRequest::default())
            .await?;
    let server = Server::new(
        node.mining_address.script_pubkey(),
        mempool_sync,
        Network::Regtest,
        network_info,
        rpc.clone(),
        None,
        sample_block_template,
    )?;
    let rpc_server = jsonrpsee::server::Server::builder()
        .build("127.0.0.1:0".parse::<SocketAddr>()?)
        .await?;
    let rpc_addr = rpc_server.local_addr()?;
    // Dropping the handle stops the server — keep it alive for the test.
    let _rpc_server_handle = rpc_server.start(server.into_rpc());
    let client = jsonrpsee::http_client::HttpClientBuilder::default()
        .max_response_size(1 << 30)
        .request_timeout(Duration::from_secs(60))
        .build(format!("http://{rpc_addr}"))?;

    let template =
        get_template(&client, BlockTemplateRequest::default()).await?;
    let txs_weight =
        Weight::from_wu(template.transactions.iter().map(|tx| tx.weight).sum());
    let limit = Weight::MAX_BLOCK - DEFAULT_BLOCK_RESERVED_WEIGHT;
    anyhow::ensure!(
        template.transactions.len() < mempool_txids.len(),
        "the mempool should hold more txs than fit in a template"
    );
    anyhow::ensure!(
        txs_weight <= limit,
        "template txs weigh {txs_weight}, leaving less than the reserved \
         {DEFAULT_BLOCK_RESERVED_WEIGHT} of {}",
        Weight::MAX_BLOCK
    );
    // Otherwise the check above says nothing about the reserve
    anyhow::ensure!(
        txs_weight + SMALL_TX_MAX_WEIGHT > limit,
        "template txs weigh {txs_weight}, the template should be filled up \
         to the limit of {limit}"
    );

    task_errors.ensure_empty("gbt block reserved weight")?;
    Ok(())
}
