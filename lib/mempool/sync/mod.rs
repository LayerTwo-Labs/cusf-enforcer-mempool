use std::{
    collections::VecDeque,
    sync::Arc,
    task::{Poll, Waker},
    time::Instant,
};

use bitcoin::{BlockHash, OutPoint, ScriptBuf, Transaction, Txid};
use bitcoin_jsonrpsee::{
    client::{
        GetBlockClient as _, GetRawTransactionClient as _,
        GetRawTransactionVerbose, U8Witness,
    },
    jsonrpsee::{
        core::{
            ClientError as JsonRpcError,
            params::{ArrayParams, BatchRequestBuilder, ObjectParams},
        },
        types::ErrorObject,
    },
};

use futures::{
    future::{BoxFuture, FusedFuture, FutureExt as _},
    stream::{self, BoxStream, Stream, StreamExt as _},
};
use hashlink::LinkedHashSet;
use nonempty::NonEmpty;
use parking_lot::Mutex;
use thiserror::Error;

use crate::zmq::{
    BlockHashEvent, BlockHashMessage, SequenceMessage, SequenceStream,
    SequenceStreamError, TxHashEvent, TxHashMessage,
};

mod abandoned_pool;
pub(in crate::mempool) mod task;

pub use task::MempoolSync;
pub use task::{SyncTaskError as InitialSyncMempoolError, init_sync_mempool};

/// Items requested while syncing
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum RequestItem {
    Block(BlockHash),
    /// Reject a block
    RejectBlock(BlockHash),
    /// Reject a tx
    RejectTx(Txid),
    /// Bool indicating if the tx is a mempool tx.
    /// `false` if the tx is needed as a dependency for a mempool tx
    Tx(Txid, bool),
    /// A confirmed output spent by a mempool tx, from the node's UTXO set.
    /// Needed for the spending tx's sigop cost.
    TxOut(OutPoint),
}

/// Batched items requested while syncing
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum BatchedRequestItem {
    BatchRejectTx(NonEmpty<Txid>),
    /// Bool indicating if the tx is a mempool tx.
    /// `false` if the tx is needed as a dependency for a mempool tx
    BatchTx(NonEmpty<(Txid, bool)>),
    BatchTxOut(NonEmpty<OutPoint>),
    Single(RequestItem),
}

impl BatchedRequestItem {
    /// The bitcoind RPC method this request is dispatched as.
    fn rpc_method(&self) -> &'static str {
        match self {
            Self::BatchRejectTx(_) | Self::Single(RequestItem::RejectTx(_)) => {
                "prioritisetransaction"
            }
            Self::Single(RequestItem::RejectBlock(_)) => "invalidateblock",
            Self::BatchTx(_) | Self::Single(RequestItem::Tx(..)) => {
                "getrawtransaction"
            }
            Self::Single(RequestItem::Block(_)) => "getblock",
            Self::BatchTxOut(_) | Self::Single(RequestItem::TxOut(_)) => {
                "gettxout"
            }
        }
    }
}

#[derive(Debug, Default)]
struct RequestQueueInner {
    queue: Mutex<LinkedHashSet<RequestItem>>,
    waker: Mutex<Option<Waker>>,
}

#[derive(Clone, Debug, Default)]
#[repr(transparent)]
struct RequestQueue {
    inner: Arc<RequestQueueInner>,
}

impl RequestQueue {
    /// Remove the request from the queue, if it exists
    fn remove(&self, request: &RequestItem) {
        self.inner.queue.lock().remove(request);
    }

    /// Push the request to the back, if it does not already exist
    fn push_back(&self, request: RequestItem) {
        self.inner.queue.lock().replace(request);
        if let Some(waker) = self.inner.waker.lock().take() {
            waker.wake()
        }
    }

    /// Push the request to the front, if it does not already exist
    fn push_front(&self, request: RequestItem) {
        let mut queue_lock = self.inner.queue.lock();
        queue_lock.replace(request);
        queue_lock.to_front(&request);
        if let Some(waker) = self.inner.waker.lock().take() {
            waker.wake()
        }
    }
}

impl Stream for RequestQueue {
    type Item = BatchedRequestItem;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let mut queue_lock = self.inner.queue.lock();
        *self.inner.waker.lock() = Some(cx.waker().clone());
        match queue_lock.pop_front() {
            Some(
                request @ (RequestItem::Block(_) | RequestItem::RejectBlock(_)),
            ) => Poll::Ready(Some(BatchedRequestItem::Single(request))),
            Some(RequestItem::RejectTx(txid)) => {
                let mut txids = NonEmpty::new(txid);
                while let Some(&RequestItem::RejectTx(txid)) =
                    queue_lock.front()
                {
                    queue_lock.pop_front();
                    txids.push(txid);
                }
                let batched_request = if txids.tail.is_empty() {
                    BatchedRequestItem::Single(RequestItem::RejectTx(
                        txids.head,
                    ))
                } else {
                    BatchedRequestItem::BatchRejectTx(txids)
                };
                Poll::Ready(Some(batched_request))
            }
            Some(RequestItem::Tx(txid, in_mempool)) => {
                let mut txids = NonEmpty::new((txid, in_mempool));
                while txids.len() < MAX_TX_REQUESTS_PER_BATCH {
                    let Some(&RequestItem::Tx(txid, in_mempool)) =
                        queue_lock.front()
                    else {
                        break;
                    };
                    queue_lock.pop_front();
                    txids.push((txid, in_mempool));
                }
                let batched_request = if txids.tail.is_empty() {
                    let (txid, in_mempool) = txids.head;
                    BatchedRequestItem::Single(RequestItem::Tx(
                        txid, in_mempool,
                    ))
                } else {
                    BatchedRequestItem::BatchTx(txids)
                };
                Poll::Ready(Some(batched_request))
            }
            Some(RequestItem::TxOut(outpoint)) => {
                let mut outpoints = NonEmpty::new(outpoint);
                while outpoints.len() < MAX_TX_REQUESTS_PER_BATCH {
                    let Some(&RequestItem::TxOut(outpoint)) =
                        queue_lock.front()
                    else {
                        break;
                    };
                    queue_lock.pop_front();
                    outpoints.push(outpoint);
                }
                Poll::Ready(Some(BatchedRequestItem::BatchTxOut(outpoints)))
            }
            None => Poll::Pending,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum SyncAction {
    /// Insert tx
    InsertTx(Txid),
    /// Apply ZMQ sequence message
    SequenceMessage(SequenceMessage),
}

/// Head of the sync action queue.
/// Includes the time at which the action reached the head of the queue.
#[derive(Debug)]
struct SyncActionQueueHead {
    action: SyncAction,
    /// The time at which the action reached the head of the queue.
    reached_head_time: Instant,
}

/// Queue of sync actions.
/// Tracks how long an action has been at the head of the queue.
#[derive(Debug, Default)]
struct SyncActionQueue {
    head: Option<SyncActionQueueHead>,
    tail: VecDeque<SyncAction>,
}

impl SyncActionQueue {
    fn front(&self) -> &Option<SyncActionQueueHead> {
        &self.head
    }

    fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    fn pop_front(&mut self) -> Option<SyncAction> {
        let Self { head, tail } = self;
        let new_head = tail.pop_front().map(|action| SyncActionQueueHead {
            action,
            reached_head_time: Instant::now(),
        });
        std::mem::replace(head, new_head).map(|old_head| old_head.action)
    }

    fn push_back(&mut self, action: SyncAction) {
        let Self { head, tail } = self;
        if head.is_none() {
            assert!(tail.is_empty());
            let reached_head_time = Instant::now();
            *head = Some(SyncActionQueueHead {
                action,
                reached_head_time,
            });
        } else {
            tail.push_back(action);
        }
    }

    fn push_front(&mut self, action: SyncAction) {
        let Self { head, tail } = self;
        if let Some(old_head) = head.take() {
            tail.push_front(old_head.action);
        }
        let reached_head_time = Instant::now();
        *head = Some(SyncActionQueueHead {
            action,
            reached_head_time,
        });
    }
}

impl FromIterator<SyncAction> for SyncActionQueue {
    fn from_iter<T>(actions: T) -> Self
    where
        T: IntoIterator<Item = SyncAction>,
    {
        let mut res = Self::default();
        for action in actions.into_iter() {
            res.push_back(action)
        }
        res
    }
}

/// Maximum tx requests packed into a single batched JSON-RPC call.
///
/// Draining the queue unbounded puts every mempool txid in one request, and
/// nothing else is served until it returns, including the parent-tx fetches
/// that `insert_tx` deliberately `push_front`s because the head sync action is
/// blocked on them.
///
/// Measured on a ~77k tx mainnet mempool: unbounded, the initial sync exceeded
/// [`APPLY_SYNC_ACTION_TIMEOUT`], taking 45–80s when it did survive.
/// Capped at this value, 9 of 10 runs completed, in 25–30s.
const MAX_TX_REQUESTS_PER_BATCH: usize = 1_000;

/// Timeout waiting to apply the next sync action before its dependencies
/// were available.
const APPLY_SYNC_ACTION_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(15);

/// Future that fires once the action at the head of `action_queue` has waited
/// longer than APPLY_SYNC_ACTION_TIMEOUT for its dependencies, or stays pending
/// forever while the queue is empty.
fn apply_sync_action_timeout(
    sync_action_queue: &SyncActionQueue,
) -> BoxFuture<'static, ()> {
    let sleep_until = sync_action_queue
        .front()
        .as_ref()
        .map(|front| front.reached_head_time + APPLY_SYNC_ACTION_TIMEOUT);
    async move {
        if let Some(sleep_until) = sleep_until {
            tokio::time::sleep_until(sleep_until.into()).await
        } else {
            futures::future::pending().await
        }
    }
    .boxed()
}

#[derive(Debug, Error)]
#[repr(transparent)]
pub struct ApplySyncActionTimeoutError {
    action: Option<SyncAction>,
}

impl std::fmt::Display for ApplySyncActionTimeoutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { action } = self;
        match action {
            Some(SyncAction::InsertTx(txid)) => {
                write!(f, "Timeout while waiting to insert tx ({txid})")
            }
            Some(SyncAction::SequenceMessage(SequenceMessage::BlockHash(
                block_hash_msg,
            ))) => {
                let BlockHashMessage {
                    block_hash,
                    event,
                    zmq_seq: _,
                } = block_hash_msg;
                write!(
                    f,
                    "Timeout while waiting to apply sequence message (block {} {})",
                    block_hash,
                    match event {
                        BlockHashEvent::Connected => "connected",
                        BlockHashEvent::Disconnected => "disconnected",
                    }
                )
            }
            Some(SyncAction::SequenceMessage(SequenceMessage::TxHash(
                tx_hash_msg,
            ))) => {
                let TxHashMessage {
                    txid,
                    event,
                    mempool_seq: _,
                    zmq_seq: _,
                } = tx_hash_msg;
                write!(
                    f,
                    "Timeout while waiting to apply sequence message (tx {} {})",
                    txid,
                    match event {
                        TxHashEvent::Added => "added",
                        TxHashEvent::Removed => "removed",
                    }
                )
            }
            None => {
                write!(f, "Timeout while waiting to apply sequence message")
            }
        }
    }
}

enum ApplySyncActionResult {
    /// Sync action applied successfully
    Success {
        /// Txs that should be pushed at the front of the action queue to be
        /// applied
        push_txs_action_queue_front: Vec<Txid>,
    },
    /// Sync action could not be applied
    Pending,
}

impl From<bool> for ApplySyncActionResult {
    fn from(success: bool) -> Self {
        if success {
            Self::Success {
                push_txs_action_queue_front: Vec::new(),
            }
        } else {
            Self::Pending
        }
    }
}

/// Responses received while syncing
#[derive(Clone, Debug)]
enum ResponseItem {
    Block(Box<bitcoin_jsonrpsee::client::Block<true>>),
    RejectBlock,
    RejectTx,
}

/// Responses received while syncing
#[derive(Clone, Debug)]
enum BatchedResponseItem {
    BatchRejectTx,
    /// The outcome of a `getrawtransaction` fetch.
    ///
    /// One variant for both shapes on purpose. Fetching a single tx is just
    /// fetching a batch of one, and giving it a response variant of its own is
    /// what let the two drift apart.
    BatchTx {
        /// Bool indicating if the tx is a mempool tx.
        /// `false` if the tx is needed as a dependency for a mempool tx
        fetched: Vec<(Transaction, bool)>,
        /// Members that lost the race described on [`tx_fetch_result`].
        /// Reported alongside the rest of the fetch rather than in place of
        /// it: the other members resolved fine, and discarding them would
        /// strand every tx that was batched with the one that lost.
        unavailable: Vec<Txid>,
    },
    /// The outcome of a `gettxout` fetch. `None` if the output is not in the
    /// node's UTXO set, eg. spent by a block that we have yet to connect.
    BatchTxOut(Vec<(OutPoint, Option<ScriptBuf>)>),
    Single(ResponseItem),
}

#[derive(Debug, serde::Deserialize)]
struct GetTxOutScriptPubKey {
    hex: ScriptBuf,
}

/// `gettxout` result
#[derive(Debug, serde::Deserialize)]
struct GetTxOut {
    #[serde(rename = "scriptPubKey")]
    script_pubkey: GetTxOutScriptPubKey,
}

/// What Core answers `getrawtransaction` with when it has
/// never heard of the tx, or no longer has it.
const RPC_INVALID_ADDRESS_OR_KEY: i32 = -5;

#[derive(Debug, Error)]
pub enum RequestError {
    #[error("`{method}` RPC call failed")]
    JsonRpc {
        method: &'static str,
        #[source]
        source: JsonRpcError,
    },
    #[error("failed to deserialize `{method}` response")]
    DeserializeResponse {
        method: &'static str,
        #[source]
        source: bitcoin::consensus::encode::FromHexError,
    },
}

/// One member of a `getrawtransaction` fetch, single or batched.
///
/// `Ok(None)` is [`RPC_INVALID_ADDRESS_OR_KEY`]. The tx left the mempool while
/// the fetch was in flight, too late to cancel it.
fn tx_fetch_result(
    method: &'static str,
    entry: Result<String, ErrorObject<'_>>,
) -> Result<Option<Transaction>, RequestError> {
    match entry {
        Ok(tx_hex) => {
            let tx = bitcoin::consensus::encode::deserialize_hex(&tx_hex)
                .map_err(|source| RequestError::DeserializeResponse {
                    method,
                    source,
                })?;
            Ok(Some(tx))
        }
        Err(err) if err.code() == RPC_INVALID_ADDRESS_OR_KEY => Ok(None),
        Err(err) => Err(RequestError::JsonRpc {
            method,
            source: JsonRpcError::from(err.into_owned()),
        }),
    }
}

async fn get_tx_outs<RpcClient>(
    rpc_client: &RpcClient,
    outpoints: NonEmpty<OutPoint>,
) -> Result<BatchedResponseItem, RequestError>
where
    RpcClient: bitcoin_jsonrpsee::client::MainClient + Sync,
{
    const METHOD: &str = "gettxout";
    let mut request = BatchRequestBuilder::new();
    for outpoint in outpoints.iter() {
        let mut params = ArrayParams::new();
        params.insert(outpoint.txid).unwrap();
        params.insert(outpoint.vout).unwrap();
        // The spending tx is in the mempool, so the output is spent there
        params.insert(false).unwrap();
        request.insert(METHOD, params).unwrap();
    }
    let resp = rpc_client
        .batch_request::<Option<GetTxOut>>(request)
        // Must box due to https://github.com/rust-lang/rust/issues/100013
        .boxed()
        .await
        .map_err(|source| RequestError::JsonRpc {
            method: METHOD,
            source,
        })?;
    let txouts = outpoints
        .into_iter()
        .zip(resp)
        .map(|(outpoint, entry)| match entry {
            Ok(txout) => {
                Ok((outpoint, txout.map(|txout| txout.script_pubkey.hex)))
            }
            Err(err) => Err(RequestError::JsonRpc {
                method: METHOD,
                source: JsonRpcError::from(err.into_owned()),
            }),
        })
        .collect::<Result<_, _>>()?;
    Ok(BatchedResponseItem::BatchTxOut(txouts))
}

async fn batched_request<RpcClient>(
    rpc_client: &RpcClient,
    request: BatchedRequestItem,
) -> Result<BatchedResponseItem, RequestError>
where
    RpcClient: bitcoin_jsonrpsee::client::MainClient + Sync,
{
    const NEGATIVE_MAX_SATS: i64 = -(21_000_000 * 100_000_000);
    let method = request.rpc_method();
    match request {
        BatchedRequestItem::BatchRejectTx(txs) => {
            let mut request = BatchRequestBuilder::new();
            for txid in txs {
                let mut params = ObjectParams::new();
                params.insert("txid", txid).unwrap();
                // set priority fee to extremely negative so that it is cleared
                // from mempool as soon as possible
                params.insert("fee_delta", NEGATIVE_MAX_SATS).unwrap();
                request.insert("prioritisetransaction", params).unwrap();
            }
            let _resp: Vec<bool> = rpc_client
                .batch_request(request)
                // Must box due to https://github.com/rust-lang/rust/issues/100013
                .boxed()
                .await
                .map_err(|e| RequestError::JsonRpc { method, source: e })?
                .into_ok()
                .map_err(|mut errs| RequestError::JsonRpc {
                    method,
                    source: JsonRpcError::from(errs.next().unwrap()),
                })?
                .collect();
            Ok(BatchedResponseItem::BatchRejectTx)
        }
        BatchedRequestItem::BatchTx(txs) => {
            let mut request = BatchRequestBuilder::new();
            for (txid, _) in txs.iter().copied() {
                let mut params = ArrayParams::new();
                params.insert(txid).unwrap();
                params.insert(false).unwrap();
                request.insert("getrawtransaction", params).unwrap();
            }
            let resp = rpc_client
                .batch_request::<String>(request)
                // Must box due to https://github.com/rust-lang/rust/issues/100013
                .boxed()
                .await
                .map_err(|e| RequestError::JsonRpc { method, source: e })?;

            // `into_ok` is not usable here: it collapses the whole batch on
            // the first failed entry, which throws away every tx that did
            // resolve and loses the txid the failure belongs to. Entries come
            // back in request order, so zipping recovers it.
            let mut fetched = Vec::with_capacity(txs.len());
            let mut unavailable = Vec::new();
            for ((txid, in_mempool), entry) in txs.iter().copied().zip(resp) {
                match tx_fetch_result(method, entry)? {
                    Some(tx) => fetched.push((tx, in_mempool)),
                    None => unavailable.push(txid),
                }
            }
            Ok(BatchedResponseItem::BatchTx {
                fetched,
                unavailable,
            })
        }
        BatchedRequestItem::BatchTxOut(outpoints) => {
            get_tx_outs(rpc_client, outpoints).await
        }
        BatchedRequestItem::Single(RequestItem::TxOut(outpoint)) => {
            get_tx_outs(rpc_client, NonEmpty::new(outpoint)).await
        }
        BatchedRequestItem::Single(RequestItem::Block(block_hash)) => {
            let block = rpc_client
                .get_block(block_hash, U8Witness::<2>)
                .await
                .map_err(|e| RequestError::JsonRpc { method, source: e })?;
            let resp = ResponseItem::Block(Box::new(block));
            Ok(BatchedResponseItem::Single(resp))
        }
        BatchedRequestItem::Single(RequestItem::RejectBlock(block_hash)) => {
            let () = rpc_client
                .invalidate_block(block_hash)
                .await
                .map_err(|e| RequestError::JsonRpc { method, source: e })?;
            let resp = ResponseItem::RejectBlock;
            Ok(BatchedResponseItem::Single(resp))
        }
        BatchedRequestItem::Single(RequestItem::RejectTx(txid)) => {
            // set priority fee to extremely negative so that it is cleared
            // from mempool as soon as possible
            let _: bool = rpc_client
                .prioritize_transaction(txid, NEGATIVE_MAX_SATS)
                .await
                .map_err(|e| RequestError::JsonRpc { method, source: e })?;
            let resp = ResponseItem::RejectTx;
            Ok(BatchedResponseItem::Single(resp))
        }
        BatchedRequestItem::Single(RequestItem::Tx(txid, in_mempool)) => {
            // Still one request on the wire, but reported as a batch of one so
            // that it lands in the sync task's batched handler. See
            // [`BatchedResponseItem::BatchTx`].
            let entry = match rpc_client
                .get_raw_transaction(
                    txid,
                    GetRawTransactionVerbose::<false>,
                    None,
                )
                .await
            {
                Ok(tx_hex) => Ok(tx_hex),
                Err(JsonRpcError::Call(err)) => Err(err),
                Err(source) => {
                    return Err(RequestError::JsonRpc { method, source });
                }
            };
            let (fetched, unavailable) = match tx_fetch_result(method, entry)? {
                Some(tx) => (vec![(tx, in_mempool)], Vec::new()),
                None => (Vec::new(), vec![txid]),
            };
            Ok(BatchedResponseItem::BatchTx {
                fetched,
                unavailable,
            })
        }
    }
}

type ResponseStreamItem = Result<BatchedResponseItem, RequestError>;

/// Items processed while syncing
#[derive(Debug)]
#[must_use]
enum CombinedStreamItem {
    ZmqSeq(Result<SequenceMessage, SequenceStreamError>),
    Response(ResponseStreamItem),
    /// Timeout while waiting to apply next sync action
    ApplySyncActionTimeout,
    /// The sync was stopped
    Shutdown,
}

/// Polls streams in a round-robin manner
struct CombinedStream<
    'sequence_msgs,
    'responses,
    ApplySyncActionTimeout,
    ShutdownSignal,
> {
    pub sequence_msgs: stream::Fuse<SequenceStream<'sequence_msgs>>,
    pub responses: stream::Fuse<BoxStream<'responses, ResponseStreamItem>>,
    pub apply_sync_action_timeout: ApplySyncActionTimeout,
    pub shutdown_signal: ShutdownSignal,
    position: u8,
}

impl<'sequence_msgs, 'responses, ApplySyncActionTimeout, ShutdownSignal>
    CombinedStream<
        'sequence_msgs,
        'responses,
        ApplySyncActionTimeout,
        ShutdownSignal,
    >
where
    ApplySyncActionTimeout: FusedFuture<Output = ()>,
    ShutdownSignal: FusedFuture<Output = ()>,
{
    fn new(
        sequence_msgs: SequenceStream<'sequence_msgs>,
        responses: BoxStream<'responses, ResponseStreamItem>,
        apply_sync_action_timeout: ApplySyncActionTimeout,
        shutdown_signal: ShutdownSignal,
    ) -> Self {
        Self {
            sequence_msgs: sequence_msgs.fuse(),
            responses: responses.fuse(),
            apply_sync_action_timeout,
            shutdown_signal,
            position: 0,
        }
    }

    fn is_done(&self) -> bool {
        let Self {
            sequence_msgs,
            responses,
            apply_sync_action_timeout,
            shutdown_signal,
            position: _,
        } = self;
        sequence_msgs.is_done()
            && responses.is_done()
            && apply_sync_action_timeout.is_terminated()
            && shutdown_signal.is_terminated()
    }
}

impl<'sequence_msgs, 'responses, ApplySeqMessageTimeout, ShutdownSignal> Stream
    for CombinedStream<
        'sequence_msgs,
        'responses,
        ApplySeqMessageTimeout,
        ShutdownSignal,
    >
where
    ApplySeqMessageTimeout: FusedFuture<Output = ()> + Send + Unpin,
    ShutdownSignal: FusedFuture<Output = ()> + Send + Unpin,
{
    type Item = CombinedStreamItem;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let mut attempts = 0;
        while attempts < 4 {
            match self.position {
                0 => {
                    if !self.sequence_msgs.is_done()
                        && let Poll::Ready(Some(res)) =
                            self.sequence_msgs.poll_next_unpin(cx)
                    {
                        self.position = 1;
                        return Poll::Ready(Some(CombinedStreamItem::ZmqSeq(
                            res,
                        )));
                    }
                }
                1 => {
                    if !self.responses.is_done()
                        && let Poll::Ready(Some(res)) =
                            self.responses.poll_next_unpin(cx)
                    {
                        self.position = 2;
                        return Poll::Ready(Some(
                            CombinedStreamItem::Response(res),
                        ));
                    }
                }
                2 => {
                    if !self.apply_sync_action_timeout.is_terminated()
                        && let Poll::Ready(()) =
                            self.apply_sync_action_timeout.poll_unpin(cx)
                    {
                        self.position = 3;
                        return Poll::Ready(Some(
                            CombinedStreamItem::ApplySyncActionTimeout,
                        ));
                    }
                }
                3 => {
                    if !self.shutdown_signal.is_terminated()
                        && let Poll::Ready(()) =
                            self.shutdown_signal.poll_unpin(cx)
                    {
                        self.position = 0;
                        return Poll::Ready(Some(CombinedStreamItem::Shutdown));
                    }
                }
                _ => unreachable!(),
            }
            attempts += 1;
            self.position = (self.position + 1) % 4;
        }
        if self.is_done() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}
