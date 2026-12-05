//! Parallel dry-pass prewarming for heavy transactions.
//!
//! Reth's standard transaction prewarmer assigns one worker thread per transaction, so a single
//! 10 Mgas batch transaction (e.g. `Multicall3.aggregate3Value` with `allowFailure = false`
//! calling 15+ cold Uniswap v4 pools) issues all of its cold MDBX reads serially at `QD=1`.
//! On network-attached block storage (~0.7 ms random 4 KiB read at `QD=1`, ~0.024 ms effective at
//! `QD=32`), 1,500-2,500 cold slots take 1.5-2.3 s serially but ~50-120 ms in parallel.
//!
//! For transactions with `gas_limit >= HEAVY_TX_GAS`, this module runs fast cache-only dry passes
//! against `ExecutionCache` (zero disk I/O), using [`DryPrefetchInspector`] to keep strict batch
//! callers walking past cold-tainted sub-frame reverts, and dispatches every round's discovered
//! cold accounts, slots, and bytecodes in parallel across the 32-thread [`BalPrewarmPool`].

use super::{
    bal_prewarm_pool::BalPrewarmPool,
    prewarm::{PrewarmCacheTask, PrewarmContext},
    StateRootHintStream,
};
use alloy_consensus::{constants::KECCAK_EMPTY, transaction::Transaction as _};
use alloy_primitives::{map::HashSet, Address, Bytes, StorageKey, B256, U256};
use reth_evm::{execute::ExecutableTxFor, ConfigureEvm, Evm, RecoveredTx};
use reth_execution_cache::{ExecutionCache, TxPoolPrewarmCacheSnapshot};
use reth_primitives_traits::NodePrimitives;
use reth_provider::{
    BlockNumReader, DatabaseProviderFactory, PruneCheckpointReader, StageCheckpointReader,
    StorageSettingsCache, TryIntoHistoricalStateProvider,
};
use revm::{
    handler::FrameResult,
    interpreter::{FrameInput, InstructionResult},
    state::{AccountInfo, Bytecode},
    Database, Inspector,
};
use std::{
    convert::Infallible,
    hash::{Hash, Hasher},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc,
    },
};
use tracing::trace;

/// Minimum gas limit for a transaction to use parallel dry-pass prewarming.
///
/// Base system deposit transactions carry a 1 Mgas limit (`L1Block` + `0x4200...0030`), and dense
/// blocks carry 10-40 ordinary 1-2 Mgas transactions. Starting at 2 Mgas excludes those trivial
/// system and normal calls while catching 100% of multi-million-gas batch stallers (observed
/// live Base slow blocks ≥ 500 ms all had `max_tx_gas >= 2.17 Mgas`, with the main `Multicall3`
/// burst at 11.8-14.7 Mgas).
pub(crate) const HEAVY_TX_GAS: u64 = 2_000_000;
/// Maximum heavy transactions parallel-prewarmed per block.
///
/// Dense Base burst blocks carry up to ~16 transactions ≥ 2 Mgas (e.g. block 66,332,870 with
/// 87 txs total and a 13.8 Mgas `Multicall3` at index 45). Capping at 24 avoids starving late
/// multi-million-gas transactions in arrival order while [`HEAVY_MAX_KEYS`] bounds total I/O.
pub(crate) const HEAVY_MAX_TXS: usize = 24;
/// Maximum total cold keys dispatched to MDBX per block across all dry-pass rounds.
const HEAVY_MAX_KEYS: usize = 8_192;
/// Maximum dry-pass + parallel-warm rounds per batch of heavy transactions.
const HEAVY_ROUNDS: usize = 12;
/// Maximum cold-tainted sub-frame reverts rewritten per dry-pass transaction.
const DRY_MAX_REWRITES: usize = 256;

/// Dry-pass inspector keeping strict batch callers (`Multicall3` with `allowFailure = false`,
/// `MultiSend`, smart-wallet batchers, multi-command routers) walking past sub-frames that
/// reverted only because a cache-only read returned a placeholder.
///
/// `revm`'s `InspectorFrame` reverts the child frame's journal checkpoint BEFORE calling
/// `frame_end`, so partial dummy writes never leak into subsequent subcalls. Rewriting a
/// cold-tainted sub-frame revert (`depth >= 1`) to `InstructionResult::Return` (zero-filled to
/// the caller's fixed `return_memory_offset` when ≤ 256 bytes, else empty) lets the caller visit
/// all remaining subcalls in the same round so their cold keys warm together at `QD=32`.
/// Sub-frames that reverted with zero new cold reads (real business-logic reverts or retries of
/// already-seen cold keys) are left untouched.
#[derive(Debug)]
pub(crate) struct DryPrefetchInspector<'a> {
    cold: &'a AtomicUsize,
    cold_at_entry: Vec<usize>,
    rewrites: usize,
}

impl<'a> DryPrefetchInspector<'a> {
    pub(crate) fn new(cold: &'a AtomicUsize) -> Self {
        Self { cold, cold_at_entry: Vec::with_capacity(8), rewrites: 0 }
    }

    #[inline]
    fn cold_count(&self) -> usize {
        self.cold.load(Ordering::Relaxed)
    }
}

impl<CTX> Inspector<CTX> for DryPrefetchInspector<'_> {
    #[inline]
    fn frame_start(
        &mut self,
        _context: &mut CTX,
        _frame_input: &mut FrameInput,
    ) -> Option<FrameResult> {
        self.cold_at_entry.push(self.cold_count());
        None
    }

    #[inline]
    fn frame_end(
        &mut self,
        _context: &mut CTX,
        frame_input: &FrameInput,
        frame_result: &mut FrameResult,
    ) {
        let Some(entry_cold) = self.cold_at_entry.pop() else {
            return;
        };
        if self.cold_at_entry.is_empty() || self.rewrites >= DRY_MAX_REWRITES {
            return;
        }
        let FrameResult::Call(outcome) = frame_result else {
            return;
        };
        if !outcome.result.result.is_revert() || self.cold_count() <= entry_cold {
            return;
        }
        self.rewrites += 1;
        outcome.result.result = InstructionResult::Return;
        let ret_len = match frame_input {
            FrameInput::Call(inputs) if inputs.return_memory_offset.len() <= 256 => {
                inputs.return_memory_offset.len()
            }
            _ => 0,
        };
        outcome.result.output =
            if ret_len == 0 { Bytes::new() } else { Bytes::from(vec![0u8; ret_len]) };
    }
}

/// Deduplicated cold keys discovered during one dry-pass round.
#[derive(Debug, Default)]
struct MissedKeys {
    accounts: Vec<Address>,
    slots: Vec<(Address, StorageKey)>,
    codes: Vec<B256>,
    seen_accounts: HashSet<Address>,
    seen_slots: HashSet<(Address, StorageKey)>,
    seen_codes: HashSet<B256>,
}

impl MissedKeys {
    fn is_empty(&self) -> bool {
        self.accounts.is_empty() && self.slots.is_empty() && self.codes.is_empty()
    }

    fn len(&self) -> usize {
        self.accounts.len() + self.slots.len() + self.codes.len()
    }

    fn record_account(&mut self, addr: Address) -> bool {
        if self.seen_accounts.insert(addr) {
            self.accounts.push(addr);
            true
        } else {
            false
        }
    }

    fn record_slot(&mut self, addr: Address, key: StorageKey) -> bool {
        if self.seen_slots.insert((addr, key)) {
            self.slots.push((addr, key));
            true
        } else {
            false
        }
    }

    fn record_code(&mut self, hash: B256) -> bool {
        if self.seen_codes.insert(hash) {
            self.codes.push(hash);
            true
        } else {
            false
        }
    }

    fn truncate(&mut self, mut room: usize) {
        self.accounts.truncate(room);
        room -= self.accounts.len();
        self.slots.truncate(room);
        room -= self.slots.len();
        self.codes.truncate(room);
    }

    fn fingerprints(&self) -> HashSet<u64> {
        let mut set = HashSet::with_capacity_and_hasher(self.len(), Default::default());
        for a in &self.accounts {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (0u8, a).hash(&mut h);
            set.insert(h.finish());
        }
        for (a, k) in &self.slots {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (1u8, a, k).hash(&mut h);
            set.insert(h.finish());
        }
        for c in &self.codes {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (2u8, c).hash(&mut h);
            set.insert(h.finish());
        }
        set
    }
}

/// Cache-only `revm::Database` backed by [`ExecutionCache`] (and optional txpool snapshot).
///
/// Never performs disk I/O: cache hits return real values, while misses record the key in
/// [`MissedKeys`], increment `cold` once per distinct missed key, and answer with a placeholder.
#[derive(Debug)]
struct CacheOnlyScoutDb<'a> {
    caches: &'a ExecutionCache,
    txpool_snapshot: Option<&'a TxPoolPrewarmCacheSnapshot>,
    cold: &'a AtomicUsize,
    missed: &'a mut MissedKeys,
}

impl Database for CacheOnlyScoutDb<'_> {
    type Error = Infallible;

    fn basic(&mut self, address: Address) -> Result<Option<AccountInfo>, Self::Error> {
        let cached = self
            .txpool_snapshot
            .and_then(|s| s.account(&address))
            .or_else(|| self.caches.get_account(&address));
        let Some(maybe_acct) = cached else {
            if self.missed.record_account(address) {
                self.cold.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(None);
        };
        let Some(acct) = maybe_acct else {
            return Ok(None);
        };
        let code_hash = acct.bytecode_hash.unwrap_or(KECCAK_EMPTY);
        let code = if code_hash == KECCAK_EMPTY {
            Some(Bytecode::new())
        } else {
            self.txpool_snapshot
                .and_then(|s| s.bytecode(&code_hash))
                .or_else(|| self.caches.get_code(&code_hash))
                .map(|c| c.map(|b| b.0).unwrap_or_default())
        };
        Ok(Some(AccountInfo {
            balance: acct.balance,
            nonce: acct.nonce,
            code_hash,
            code,
            ..Default::default()
        }))
    }

    fn code_by_hash(&mut self, code_hash: B256) -> Result<Bytecode, Self::Error> {
        if code_hash == KECCAK_EMPTY {
            return Ok(Bytecode::new());
        }
        let cached = self
            .txpool_snapshot
            .and_then(|s| s.bytecode(&code_hash))
            .or_else(|| self.caches.get_code(&code_hash));
        match cached {
            Some(code) => Ok(code.map(|b| b.0).unwrap_or_default()),
            None => {
                if self.missed.record_code(code_hash) {
                    self.cold.fetch_add(1, Ordering::Relaxed);
                }
                Ok(Bytecode::new())
            }
        }
    }

    fn storage(&mut self, address: Address, index: U256) -> Result<U256, Self::Error> {
        let key = StorageKey::from(index);
        let cached = self
            .txpool_snapshot
            .and_then(|s| s.storage(address, key))
            .or_else(|| self.caches.get_storage(address, key));
        match cached {
            Some(val) => Ok(val),
            None => {
                if self.missed.record_slot(address, key) {
                    self.cold.fetch_add(1, Ordering::Relaxed);
                }
                Ok(U256::ZERO)
            }
        }
    }

    fn block_hash(&mut self, _number: u64) -> Result<B256, Self::Error> {
        Ok(B256::ZERO)
    }
}

/// Ensures [`BalPrewarmPool::end_block`] always runs when [`prewarm_heavy_txs`] exits.
struct PoolBlockGuard<'a>(&'a BalPrewarmPool);

impl Drop for PoolBlockGuard<'_> {
    fn drop(&mut self) {
        self.0.end_block();
    }
}

/// Sorts heavy transactions heaviest-first so a late 14 Mgas `Multicall3` always claims dry-pass
/// and key-budget priority ahead of earlier 2-4 Mgas transactions in the same block.
fn sort_heaviest_first<N: NodePrimitives, Tx: RecoveredTx<N::SignedTx>>(batch: &mut [(usize, Tx)]) {
    batch.sort_by(|a, b| {
        b.1.tx().gas_limit().cmp(&a.1.tx().gas_limit()).then_with(|| a.0.cmp(&b.0))
    });
}

/// Runs cache-only dry-pass discovery and `QD=32` parallel MDBX warming for heavy transactions
/// arriving on `heavy_rx`, then runs the normal prewarm worker on each warm transaction so
/// state-root hints stay populated.
pub(crate) fn prewarm_heavy_txs<N, P, Evm, Tx>(
    ctx: &PrewarmContext<N, P, Evm>,
    heavy_rx: mpsc::Receiver<(usize, Tx)>,
    state_root_hint_stream: Option<&StateRootHintStream>,
) where
    N: NodePrimitives,
    P: DatabaseProviderFactory + Clone + 'static,
    P::Provider: BlockNumReader
        + PruneCheckpointReader
        + StageCheckpointReader
        + StorageSettingsCache
        + TryIntoHistoricalStateProvider
        + 'static,
    Evm: ConfigureEvm<Primitives = N> + 'static,
    Tx: ExecutableTxFor<Evm> + RecoveredTx<N::SignedTx> + Clone + Send + 'static,
{
    let (Some(saved_cache), Some(pool)) = (&ctx.saved_cache, &ctx.heavy_prewarm_pool) else {
        return;
    };

    let Ok(first) = heavy_rx.recv() else {
        return;
    };
    if ctx.should_stop() {
        return;
    }

    let caches = saved_cache.cache().clone();
    let provider_builder = ctx.provider.clone();
    let build = Arc::new(move || provider_builder.build());
    pool.begin_block_with_cancel(
        build,
        caches.clone(),
        ctx.env.txpool_snapshot.clone(),
        Some(Arc::clone(&ctx.terminate_execution)),
    );
    let _guard = PoolBlockGuard(pool);

    let mut dry_env = ctx.env.evm_env.clone();
    dry_env.cfg_env.disable_nonce_check = true;
    dry_env.cfg_env.disable_balance_check = true;
    dry_env.cfg_env.disable_base_fee = true;
    dry_env.cfg_env.disable_fee_charge = true;

    let mut pending_batch: Vec<(usize, Tx)> = vec![first];
    let mut total_warmed = 0usize;

    while !pending_batch.is_empty() && !ctx.should_stop() {
        while let Ok(item) = heavy_rx.try_recv() {
            pending_batch.push(item);
        }
        sort_heaviest_first::<N, Tx>(&mut pending_batch);

        let mut prev_keys: HashSet<u64> = HashSet::default();
        for round in 0..HEAVY_ROUNDS {
            let room = HEAVY_MAX_KEYS.saturating_sub(total_warmed);
            if room == 0 || ctx.should_stop() {
                break;
            }

            // Pick up any additional heavy txs that arrived during the previous flush.
            let mut newly_arrived = false;
            while let Ok(item) = heavy_rx.try_recv() {
                pending_batch.push(item);
                newly_arrived = true;
            }
            if newly_arrived {
                sort_heaviest_first::<N, Tx>(&mut pending_batch);
                prev_keys.clear();
            }

            let executed = ctx.executed_tx_index.load(Ordering::Relaxed);
            pending_batch.retain(|(idx, _)| *idx >= executed);
            if pending_batch.is_empty() {
                break;
            }

            let mut missed = MissedKeys::default();
            let cold = AtomicUsize::new(0);
            for (_, tx) in &pending_batch {
                if ctx.should_stop() {
                    break;
                }
                let db = CacheOnlyScoutDb {
                    caches: &caches,
                    txpool_snapshot: ctx.env.txpool_snapshot.as_ref(),
                    cold: &cold,
                    missed: &mut missed,
                };
                let mut evm = ctx.evm_config.evm_with_env_and_inspector(
                    db,
                    dry_env.clone(),
                    DryPrefetchInspector::new(&cold),
                );
                let (tx_env, _) = tx.clone().into_parts();
                let _ = evm.transact(tx_env);
            }

            missed.truncate(room);
            if missed.is_empty() || ctx.should_stop() {
                break;
            }

            let cur_keys = missed.fingerprints();
            if round > 0 {
                let repeats = cur_keys.iter().filter(|k| prev_keys.contains(k)).count();
                if repeats * 2 >= cur_keys.len() {
                    break;
                }
            }
            prev_keys = cur_keys;

            let batch_len = missed.len();
            total_warmed += batch_len;
            trace!(
                target: "engine::tree::payload_processor::prewarm",
                round,
                heavy_txs = pending_batch.len(),
                accounts = missed.accounts.len(),
                slots = missed.slots.len(),
                codes = missed.codes.len(),
                "Dispatching parallel heavy-tx prewarm round"
            );

            for addr in missed.accounts {
                pool.warm_account(addr);
            }
            for hash in missed.codes {
                pool.warm_bytecode(hash);
            }
            for (addr, slot) in missed.slots {
                pool.warm_storage(addr, slot);
            }
            pool.flush();
        }

        // Now that the heavy batch's state is warm in `ExecutionCache`, run `transact_worker`
        // for any still-unexecuted tx so `StateRootHintStream` receives its sparse-trie hints.
        let done_batch = std::mem::take(&mut pending_batch);
        for (index, tx) in done_batch {
            if ctx.should_stop() {
                return;
            }
            if index < ctx.executed_tx_index.load(Ordering::Relaxed) {
                continue;
            }
            PrewarmCacheTask::transact_worker(ctx, index, tx, state_root_hint_stream);
        }

        if ctx.should_stop() {
            break;
        }
        if let Ok(next) = heavy_rx.recv() {
            pending_batch.push(next);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::payload_processor::bal_prewarm_pool::HEAVY_PREWARM_THREADS;
    use alloy_evm::{eth::EthEvmFactory, EvmEnv, EvmFactory};
    use alloy_primitives::keccak256;
    use reth_primitives_traits::{Account, Bytecode as RethBytecode};
    use reth_provider::{
        AccountReader, BlockHashReader, BytecodeReader, HashedPostStateProvider, ProviderResult,
        StateProofProvider, StateProvider, StateProviderBox, StateRootProvider,
        StorageRootProvider,
    };
    use revm::context::{BlockEnv, CfgEnv, TxEnv};
    use revm::primitives::hardfork::SpecId;
    use std::{
        collections::HashMap,
        sync::atomic::AtomicBool,
        time::{Duration, Instant},
    };

    /// Pool-like target: reads `s1 = SLOAD(CALLDATALOAD(0))`; reverts if 0;
    /// reads `s2 = SLOAD(s1)`; reverts if 0; otherwise returns `s2` (32 bytes).
    fn two_hop_target_code() -> Vec<u8> {
        vec![
            0x60, 0x00, 0x35, // PUSH1 0, CALLDATALOAD
            0x54, 0x80, 0x60, 0x0c, 0x57, 0x60, 0x00, 0x80, 0xfd, // hop 1
            0x5b, 0x54, 0x80, 0x60, 0x16, 0x57, 0x60, 0x00, 0x80, 0xfd, // hop 2
            0x5b, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3, // RETURN(0,32)
        ]
    }

    /// Strict batch (`allowFailure = false`): calls `target` with `i = n..=1`
    /// using `ret_size` (0 for Multicall3, 32 for fixed ABI return) and reverts
    /// if any subcall reverts or returns fewer than `ret_size` bytes.
    fn strict_batch_code(target: Address, n: u8, ret_size: u8) -> Vec<u8> {
        let mut c = vec![
            0x60, n, // 0x00: PUSH1 n
            0x5b, // 0x02: JUMPDEST
            0x80, 0x60, 0x00, 0x52, // 0x03: MSTORE(0, i)
            0x60, ret_size, // 0x07: retSize
            0x60, 0x20, // 0x09: retOffset = 32
            0x60, 0x20, // 0x0b: argsSize = 32
            0x60, 0x00, // 0x0d: argsOffset = 0
            0x60, 0x00, // 0x0f: value = 0
            0x73, // 0x11: PUSH20 target
        ];
        c.extend_from_slice(target.as_slice());
        c.extend_from_slice(&[
            0x5a, 0xf1, // 0x26: GAS, CALL
            0x60, 0x2f, 0x57, // 0x28: JUMPI 0x2f
            0x60, 0x00, 0x80, 0xfd, // 0x2b: REVERT
            0x5b, // 0x2f: JUMPDEST
        ]);
        if ret_size > 0 {
            c.extend_from_slice(&[
                0x60, ret_size, 0x3d, 0x10, // rds < ret_size
                0x15, // !(rds < ret_size)
                0x60, 0x00, 0x57, // JUMPI ok
                0x60, 0x00, 0x80, 0xfd, // REVERT
                0x5b, // JUMPDEST
            ]);
            let jd = (c.len() - 1) as u8;
            let len = c.len();
            c[len - 7] = jd;
        }
        c.extend_from_slice(&[
            0x60, 0x01, 0x90, 0x03, // i - 1
            0x80, 0x60, 0x02, 0x57, // loop while != 0
            0x00, // STOP
        ]);
        c
    }

    fn insert_contract(cache: &ExecutionCache, addr: Address, code: Vec<u8>) {
        let bytes = Bytes::from(code);
        let hash = keccak256(&bytes);
        cache.insert_code(hash, Some(RethBytecode::new_raw(bytes)));
        cache.insert_account(
            addr,
            Some(Account { nonce: 1, balance: U256::ZERO, bytecode_hash: Some(hash) }),
        );
    }

    /// Latency-injected in-memory `StateProvider` mimicking cold MDBX disk reads on Nirvana ABS.
    #[derive(Clone)]
    struct SlowDiskProvider {
        accounts: Arc<HashMap<Address, Account>>,
        codes: Arc<HashMap<B256, RethBytecode>>,
        slots: Arc<HashMap<(Address, StorageKey), U256>>,
        read_delay: Duration,
        disk_reads: Arc<AtomicUsize>,
    }

    impl BlockHashReader for SlowDiskProvider {
        fn block_hash(&self, _number: alloy_primitives::BlockNumber) -> ProviderResult<Option<B256>> {
            Ok(Some(B256::ZERO))
        }
        fn canonical_hashes_range(
            &self,
            _start: alloy_primitives::BlockNumber,
            _end: alloy_primitives::BlockNumber,
        ) -> ProviderResult<Vec<B256>> {
            Ok(Vec::new())
        }
    }

    impl AccountReader for SlowDiskProvider {
        fn basic_account(&self, address: &Address) -> ProviderResult<Option<Account>> {
            self.disk_reads.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(self.read_delay);
            Ok(self.accounts.get(address).copied())
        }
    }

    impl BytecodeReader for SlowDiskProvider {
        fn bytecode_by_hash(&self, code_hash: &B256) -> ProviderResult<Option<RethBytecode>> {
            self.disk_reads.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(self.read_delay);
            Ok(self.codes.get(code_hash).cloned())
        }
    }

    impl StateRootProvider for SlowDiskProvider {
        fn state_root(&self, _hashed_state: reth_trie::HashedPostState) -> ProviderResult<B256> {
            Ok(B256::ZERO)
        }
        fn state_root_from_nodes(&self, _input: reth_trie::TrieInput) -> ProviderResult<B256> {
            Ok(B256::ZERO)
        }
        fn state_root_with_updates(
            &self,
            _hashed_state: reth_trie::HashedPostState,
        ) -> ProviderResult<(B256, reth_trie::updates::TrieUpdates)> {
            Ok((B256::ZERO, Default::default()))
        }
        fn state_root_from_nodes_with_updates(
            &self,
            _input: reth_trie::TrieInput,
        ) -> ProviderResult<(B256, reth_trie::updates::TrieUpdates)> {
            Ok((B256::ZERO, Default::default()))
        }
    }

    impl StorageRootProvider for SlowDiskProvider {
        fn storage_root(
            &self,
            _address: Address,
            _hashed_storage: reth_trie::HashedStorage,
        ) -> ProviderResult<B256> {
            Ok(B256::ZERO)
        }
        fn storage_proof(
            &self,
            _address: Address,
            _slot: B256,
            _hashed_storage: reth_trie::HashedStorage,
        ) -> ProviderResult<reth_trie::StorageProof> {
            unimplemented!()
        }
        fn storage_multiproof(
            &self,
            _address: Address,
            _slots: &[B256],
            _hashed_storage: reth_trie::HashedStorage,
        ) -> ProviderResult<reth_trie::StorageMultiProof> {
            unimplemented!()
        }
    }

    impl StateProofProvider for SlowDiskProvider {
        fn proof(
            &self,
            _input: reth_trie::TrieInput,
            _address: Address,
            _slots: &[B256],
        ) -> ProviderResult<reth_trie::AccountProof> {
            unimplemented!()
        }
        fn multiproof(
            &self,
            _input: reth_trie::TrieInput,
            _targets: reth_trie::MultiProofTargets,
        ) -> ProviderResult<reth_trie::MultiProof> {
            unimplemented!()
        }
        fn witness(
            &self,
            _input: reth_trie::TrieInput,
            _target: reth_trie::HashedPostState,
            _mode: reth_trie::ExecutionWitnessMode,
        ) -> ProviderResult<Vec<Bytes>> {
            unimplemented!()
        }
    }

    impl HashedPostStateProvider for SlowDiskProvider {
        fn hashed_post_state(
            &self,
            _bundle_state: &reth_revm::db::BundleState,
        ) -> ProviderResult<reth_trie::HashedPostState> {
            Ok(Default::default())
        }
    }

    impl StateProvider for SlowDiskProvider {
        fn storage(
            &self,
            account: Address,
            storage_key: StorageKey,
        ) -> ProviderResult<Option<alloy_primitives::StorageValue>> {
            self.disk_reads.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(self.read_delay);
            Ok(self.slots.get(&(account, storage_key)).copied())
        }
    }

    /// End-to-end parallel prewarm proof: a 24-subcall × 2-hop strict `allowFailure = false`
    /// batch (48 cold storage slots @ 40 ms each = 1,920 ms serially at QD=1) warms in 2 parallel
    /// rounds via `CacheOnlyScoutDb` + `DryPrefetchInspector` + `BalPrewarmPool(32)` in ~100 ms,
    /// leaving 0 disk misses for the subsequent real execution.
    #[test]
    fn strict_batch_warms_in_parallel_across_pool_workers() {
        let n_subcalls: u8 = 24;
        let caller = Address::repeat_byte(0x11);
        let target = Address::repeat_byte(0x22);
        let batch = Address::repeat_byte(0x33);

        let caches = ExecutionCache::new(32 * 1024 * 1024);
        caches.insert_account(
            caller,
            Some(Account { nonce: 0, balance: U256::from(10u64).pow(U256::from(18)), bytecode_hash: None }),
        );
        insert_contract(&caches, target, two_hop_target_code());
        insert_contract(&caches, batch, strict_batch_code(target, n_subcalls, 32));

        let mut slots = HashMap::new();
        for i in 1..=(n_subcalls as u64) {
            slots.insert((target, StorageKey::from(U256::from(i))), U256::from(1_000 + i));
            slots.insert((target, StorageKey::from(U256::from(1_000 + i))), U256::from(2_000 + i));
        }

        let delay = Duration::from_millis(40);
        let disk_reads = Arc::new(AtomicUsize::new(0));
        let provider = SlowDiskProvider {
            accounts: Arc::new(HashMap::new()),
            codes: Arc::new(HashMap::new()),
            slots: Arc::new(slots),
            read_delay: delay,
            disk_reads: Arc::clone(&disk_reads),
        };

        let mut cfg = CfgEnv::new_with_spec(SpecId::CANCUN);
        cfg.disable_nonce_check = true;
        cfg.disable_balance_check = true;
        cfg.disable_base_fee = true;
        cfg.disable_fee_charge = true;
        let env = EvmEnv { cfg_env: cfg, block_env: BlockEnv::default() };
        let tx = TxEnv::builder().caller(caller).call(batch).gas_limit(10_000_000).build().unwrap();

        // Baseline without DryPrefetchInspector: stops at subcall 0 (1 cold slot).
        {
            let mut missed = MissedKeys::default();
            let cold = AtomicUsize::new(0);
            let db = CacheOnlyScoutDb {
                caches: &caches,
                txpool_snapshot: None,
                cold: &cold,
                missed: &mut missed,
            };
            let mut evm = EthEvmFactory::default().create_evm(db, env.clone());
            let res = evm.transact(tx.clone()).unwrap().result;
            assert!(!res.is_success());
            assert_eq!(missed.slots.len(), 1, "without inspector, strict batch discovers only 1 slot");
        }

        // Parallel warming through BalPrewarmPool(32) with DryPrefetchInspector.
        let pool = BalPrewarmPool::new(HEAVY_PREWARM_THREADS);
        let provider_for_pool = provider.clone();
        let build = Arc::new(move || -> ProviderResult<StateProviderBox> {
            Ok(Box::new(provider_for_pool.clone()))
        });
        let cancel = Arc::new(AtomicBool::new(false));
        pool.begin_block_with_cancel(build, caches.clone(), None, Some(cancel));

        let t0 = Instant::now();
        let mut rounds = 0usize;
        for _ in 0..HEAVY_ROUNDS {
            let mut missed = MissedKeys::default();
            let cold = AtomicUsize::new(0);
            let db = CacheOnlyScoutDb {
                caches: &caches,
                txpool_snapshot: None,
                cold: &cold,
                missed: &mut missed,
            };
            let mut evm = EthEvmFactory::default().create_evm_with_inspector(
                db,
                env.clone(),
                DryPrefetchInspector::new(&cold),
            );
            let _ = evm.transact(tx.clone());
            if missed.is_empty() {
                break;
            }
            rounds += 1;
            for (a, s) in missed.slots {
                pool.warm_storage(a, s);
            }
            pool.flush();
        }
        let elapsed = t0.elapsed();
        pool.end_block();
        println!(
            "reth heavy-tx prewarm (24 strict subcalls x 2 hops = 48 cold slots @ {delay:?}): {rounds} rounds in {elapsed:?} (serial QD=1: {:?})",
            delay * 48
        );

        assert_eq!(rounds, 2, "all 24 subcalls must converge in exactly 2 parallel hop rounds");
        assert_eq!(disk_reads.load(Ordering::Relaxed), 48, "all 48 cold slots read from disk");
        assert!(
            elapsed < delay * 6,
            "48 cold slots @ {delay:?} warmed in {elapsed:?}; serial QD=1 is {:?}",
            delay * 48
        );

        // Final real execution (no inspector) must succeed with 0 cold misses.
        let mut missed = MissedKeys::default();
        let cold = AtomicUsize::new(0);
        let db = CacheOnlyScoutDb {
            caches: &caches,
            txpool_snapshot: None,
            cold: &cold,
            missed: &mut missed,
        };
        let mut evm = EthEvmFactory::default().create_evm(db, env);
        let res = evm.transact(tx).unwrap().result;
        assert!(res.is_success(), "real execution on warmed ExecutionCache must succeed");
        assert!(missed.is_empty(), "real execution must hit 0 cold misses after parallel prewarm");
    }

    #[test]
    fn heavy_threshold_skips_system_deposits_and_prioritizes_heaviest_tx() {
        use alloy_consensus::{Signed, TxEip1559};
        use alloy_primitives::Signature;
        use reth_ethereum_primitives::{EthPrimitives, TransactionSigned};
        use reth_primitives_traits::Recovered;

        let make_tx = |gas_limit: u64, nonce: u64| {
            let tx = TxEip1559 { gas_limit, nonce, ..Default::default() };
            let sig = Signature::new(U256::from(1), U256::from(2), false);
            let env = TransactionSigned::Eip1559(Signed::new_unchecked(tx, sig, B256::ZERO));
            Recovered::new_unchecked(env, Address::ZERO)
        };

        // Base's two 1 Mgas system deposits must stay below HEAVY_TX_GAS.
        assert!(1_000_000 < HEAVY_TX_GAS);
        assert!(2_000_000 >= HEAVY_TX_GAS);
        // Must comfortably fit dense burst blocks (observed up to 16 txs >= 2 Mgas).
        assert!(HEAVY_MAX_TXS >= 16);

        let mut batch = vec![
            (14usize, make_tx(2_000_000, 1)),
            (22usize, make_tx(4_000_000, 2)),
            (45usize, make_tx(13_801_021, 3)),
            (59usize, make_tx(4_000_000, 4)),
        ];
        sort_heaviest_first::<EthPrimitives, _>(&mut batch);
        let order: Vec<(usize, u64)> =
            batch.iter().map(|(i, tx)| (*i, tx.tx().gas_limit())).collect();
        assert_eq!(
            order,
            vec![(45, 13_801_021), (22, 4_000_000), (59, 4_000_000), (14, 2_000_000)]
        );
    }
}
