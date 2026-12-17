//! chainvisor semantic delta emitter (`CV_EXEX_DELTA_SPOOL`).
//!
//! An Execution Extension that writes one CVSD v1 segment per canonical
//! block into a spool directory. A host-side uploader ships spool files to
//! the object store, where readers tail them. The wire format is defined
//! by `cvsd/src/record.rs` in the chainvisor repo; this emitter and the
//! RPC-derived one there produce the same records, so a reader cannot tell
//! which one fed it.
//!
//! ## Why this exists when an RPC emitter already works
//!
//! `trace_replayBlockTransactions` can only see state that TRANSACTIONS
//! changed. Post-Prague, some state is written by system calls outside any
//! transaction (EIP-4788 beacon roots, EIP-2935 block hashes, EIP-7002 and
//! EIP-7251 request queues), and withdrawals credit balances outside
//! transactions too. This ExEx reads the node's own `ExecutionOutcome`,
//! which contains every change from every source — so its segments have no
//! declared gaps, and it costs the node nothing to produce because the
//! block was just executed.
//!
//! ## Inert unless configured
//!
//! Installed only when `CV_EXEX_DELTA_SPOOL` is set (see `main.rs`), so a
//! build carrying this code behaves exactly like one without it until an
//! operator opts in.
//!
//! ## It must never take the node down
//!
//! An ExEx that returns `Err` kills the node. This is an OBSERVER: a full
//! spool disk is not a reason to stop a writer whose whole job is to keep
//! producing chain data. So a write failure is logged loudly every time,
//! and after `PARK_AFTER` consecutive failures the emitter stops writing
//! and says exactly what an operator must do — while still acknowledging
//! `FinishedHeight` so the ExEx WAL cannot grow without bound. The stream
//! going quiet is visible to every reader as a stalled head; it is not a
//! silent workaround.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use reth_ethereum_primitives::EthPrimitives;
use reth_execution_types::Chain;
use reth_exex::{ExExContext, ExExEvent};
use reth_node_api::{FullNodeComponents, NodeTypes};
use reth_revm::db::{states::reverts::AccountInfoRevert, BundleState};
use revm_primitives::{Address, Bytes, B256, KECCAK_EMPTY, U256};
use serde_json::{json, Value};
use tracing::{error, info, warn};

/// Consecutive spool failures after which the emitter stops trying.
const PARK_AFTER: u32 = 50;

/// CVSD wire version. Must match `cvsd::record::WIRE_V`.
const WIRE_V: u32 = 1;

pub(crate) async fn run<Node>(mut ctx: ExExContext<Node>, dir: PathBuf) -> eyre::Result<()>
where
    Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>,
{
    // The only failure that is allowed to abort start-up: if the spool
    // directory cannot exist at all, the operator misconfigured the mount
    // and should hear about it before the node starts serving.
    std::fs::create_dir_all(&dir)?;
    info!(target: "cv::exex", dir = %dir.display(), wire_v = WIRE_V, "cv-delta emitter started");

    let mut failures: u32 = 0;
    let mut parked = false;
    let mut emitted: u64 = 0;

    while let Some(result) = ctx.notifications.next().await {
        let notification = match result {
            Ok(n) => n,
            Err(e) => {
                // Losing the notification stream is not something an
                // observer can repair; report and stop observing.
                error!(target: "cv::exex", error = %e, "notification stream failed; emitter stopping");
                return Ok(());
            }
        };

        if let Some(reverted) = notification.reverted_chain() {
            if !parked {
                let range = reverted.range();
                match write_revert(&dir, &reverted) {
                    Ok(bytes) => warn!(
                        target: "cv::exex", ?range, bytes,
                        "cv-delta: emitted revert marker (reorg)"
                    ),
                    Err(e) => {
                        failures += 1;
                        error!(target: "cv::exex", ?range, error = %format!("{e:#}"), "cv-delta: revert spool write failed");
                    }
                }
            }
        }

        if let Some(committed) = notification.committed_chain() {
            let tip = committed.tip().num_hash();
            if !parked {
                let started = Instant::now();
                match emit_chain(&dir, &committed) {
                    Ok(stats) => {
                        failures = 0;
                        emitted += stats.blocks;
                        info!(
                            target: "cv::exex",
                            range = ?committed.range(),
                            blocks = stats.blocks,
                            accounts = stats.accounts,
                            slots = stats.slots,
                            code = stats.code,
                            bytes = stats.bytes,
                            build_ms = started.elapsed().as_millis() as u64,
                            block_age_secs = now_unix().saturating_sub(committed.tip().header().timestamp),
                            total_emitted = emitted,
                            "cv-delta: emitted segments"
                        );
                    }
                    Err(e) => {
                        failures += 1;
                        error!(
                            target: "cv::exex",
                            range = ?committed.range(),
                            consecutive_failures = failures,
                            error = %format!("{e:#}"),
                            "cv-delta: spool write failed"
                        );
                        if failures >= PARK_AFTER {
                            parked = true;
                            error!(
                                target: "cv::exex",
                                dir = %dir.display(),
                                "cv-delta PARKED after {PARK_AFTER} consecutive failures. The node is \
                                 UNAFFECTED and keeps committing blocks, but the semantic delta \
                                 stream has stopped and every reader will see its head stall. \
                                 Operator: check free space and permissions on the spool directory, \
                                 confirm the uploader is draining it, then restart the guest to \
                                 resume emitting."
                            );
                        }
                    }
                }
            }
            // Always acknowledged, parked or not: this is what lets the
            // ExEx WAL prune. Withholding it would turn a stopped emitter
            // into unbounded disk growth on the writer.
            ctx.events.send(ExExEvent::FinishedHeight(tip))?;
        }
    }
    Ok(())
}

#[derive(Default)]
struct Stats {
    blocks: u64,
    accounts: usize,
    slots: usize,
    code: usize,
    bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AcctFields {
    balance: U256,
    nonce: u64,
    code_hash: B256,
}

fn acct_fields(i: &reth_revm::state::AccountInfo) -> AcctFields {
    AcctFields {
        balance: i.balance,
        nonce: i.nonce,
        code_hash: i.code_hash,
    }
}

fn original_acct(aggregate: &BundleState, addr: &Address) -> Option<AcctFields> {
    aggregate
        .state
        .get(addr)
        .and_then(|a| a.original_info.as_ref().map(acct_fields))
}

fn original_slot(aggregate: &BundleState, addr: &Address, key: &U256) -> U256 {
    aggregate
        .state
        .get(addr)
        .and_then(|a| a.storage.get(key))
        .map(|s| s.previous_or_original_value)
        .unwrap_or(U256::ZERO)
}

fn bundle_acct_or_original(
    cur: &BundleState,
    aggregate: &BundleState,
    addr: &Address,
) -> Option<AcctFields> {
    match cur.state.get(addr) {
        Some(a) => a.info.as_ref().map(acct_fields),
        None => original_acct(aggregate, addr),
    }
}

fn bundle_slot_or_original(
    cur: &BundleState,
    aggregate: &BundleState,
    addr: &Address,
    key: &U256,
) -> U256 {
    match cur.state.get(addr).and_then(|a| a.storage.get(key)) {
        Some(s) => s.present_value,
        None => original_slot(aggregate, addr, key),
    }
}

/// Emit one segment per block in the chain.
///
/// A notification at tip carries a single block, and then the aggregate
/// bundle IS that block's delta: original values on one side, present
/// values on the other. During a multi-block notification (pipeline sync)
/// we clone the bundle once and step `revert_latest()` backward from tip
/// to first, touching only the accounts and slots in each block's own
/// revert entry (`O(sum k_block)` instead of cloning the full bundle per block).
fn emit_chain(dir: &Path, chain: &Chain<EthPrimitives>) -> eyre::Result<Stats> {
    let range = chain.range();
    let (first, tip) = (*range.start(), *range.end());
    let aggregate = chain.execution_outcome();
    let mut stats = Stats::default();

    if first == tip {
        let block = chain.tip();
        let mut seg_stats = Stats::default();
        let delta = build_single_block_delta(&aggregate.bundle, &mut seg_stats);
        write_block_segment(dir, block.header(), block.hash(), delta, &seg_stats, &mut stats)?;
        return Ok(stats);
    }

    let blocks: Vec<_> = chain.blocks_iter().collect();
    eyre::ensure!(
        aggregate.bundle.reverts.len() == blocks.len(),
        "cv-delta: bundle reverts len ({}) != blocks len ({}) for range {first}..={tip}",
        aggregate.bundle.reverts.len(),
        blocks.len()
    );

    let mut bundle = aggregate.bundle.clone();
    for block in blocks.into_iter().rev() {
        let mut seg_stats = Stats::default();
        let delta = step_revert_delta(&mut bundle, &aggregate.bundle, &mut seg_stats)?;
        write_block_segment(dir, block.header(), block.hash(), delta, &seg_stats, &mut stats)?;
    }
    Ok(stats)
}

fn write_block_segment(
    dir: &Path,
    header: &<EthPrimitives as reth_node_api::NodePrimitives>::BlockHeader,
    block_hash: B256,
    delta: Value,
    seg_stats: &Stats,
    stats: &mut Stats,
) -> eyre::Result<()> {
    let n = header.number;
    // RLP of the consensus header, so a reader can prove every field it
    // executes against: a block hash IS the commitment to the header, so
    // `keccak256(header_rlp) == hash` certifies gas limit, base fee,
    // prevrandao, beneficiary AND the state root that base observations
    // are proved against. Without it a reader takes all of them on this
    // emitter's word, which the zero-wrong-answers bar does not allow.
    // See chainvisor docs/claims/cvsd-correctness-guarantee.md.
    let header_rlp = alloy_rlp::encode(header);
    debug_assert_eq!(
        revm_primitives::keccak256(&header_rlp),
        block_hash,
        "header RLP must hash to the block hash"
    );
    let record = json!({
        "v": WIRE_V,
        "kind": "commit",
        "block": n,
        "hash": format!("{block_hash:#x}"),
        "header_rlp": format!("0x{}", alloy_primitives::hex::encode(&header_rlp)),
        "parent": format!("{:#x}", header.parent_hash),
        "ts": header.timestamp,
        "src": "exex",
        "emit_unix": now_unix(),
        "header": {
            "gas_limit": header.gas_limit,
            "basefee": header.base_fee_per_gas.unwrap_or(0),
            "prevrandao": format!("{:#x}", header.mix_hash),
            "beneficiary": format!("{:#x}", header.beneficiary),
            "excess_blob_gas": header.excess_blob_gas,
        },
        "delta": delta,
        "unmodeled": Vec::<String>::new(),
        "unmodeled_addrs": Vec::<String>::new(),
    });
    stats.bytes += write_spool(dir, &format!("cvsd~v1~blk~{n:012}.json"), &record)?;
    stats.blocks += 1;
    stats.accounts += seg_stats.accounts;
    stats.slots += seg_stats.slots;
    stats.code += seg_stats.code;
    Ok(())
}

/// Fast path for a 1-block notification: diff `original` vs `present` directly
/// without cloning the bundle.
fn build_single_block_delta(bundle: &BundleState, stats: &mut Stats) -> Value {
    let mut touched_addrs = BTreeSet::new();
    let mut touched_slots = BTreeSet::new();
    for (addr, acct) in &bundle.state {
        touched_addrs.insert(*addr);
        for &key in acct.storage.keys() {
            touched_slots.insert((*addr, key));
        }
    }
    encode_delta(
        &touched_addrs,
        &touched_slots,
        |addr| original_acct(bundle, addr),
        |addr| bundle.state.get(addr).and_then(|a| a.info.as_ref().map(acct_fields)),
        |addr, key| original_slot(bundle, addr, key),
        |addr, key| {
            bundle
                .state
                .get(addr)
                .and_then(|a| a.storage.get(key))
                .map(|s| s.present_value)
                .unwrap_or(U256::ZERO)
        },
        bundle,
        stats,
    )
}

/// Step `cur` backward by one block via `revert_latest()`, emitting the exact
/// per-block delta from only the accounts and storage slots in that block's
/// revert entry.
fn step_revert_delta(
    cur: &mut BundleState,
    aggregate: &BundleState,
    stats: &mut Stats,
) -> eyre::Result<Value> {
    let mut touched_addrs = BTreeSet::new();
    let mut touched_slots = BTreeSet::new();
    {
        let reverts = cur
            .reverts
            .last()
            .ok_or_else(|| eyre::eyre!("cv-delta: missing revert entry for block"))?;
        for (addr, rev) in reverts {
            touched_addrs.insert(*addr);
            for &key in rev.storage.keys() {
                touched_slots.insert((*addr, key));
            }
            if rev.wipe_storage || matches!(rev.account, AccountInfoRevert::DeleteIt) {
                if let Some(acct) = cur.state.get(addr) {
                    for &key in acct.storage.keys() {
                        touched_slots.insert((*addr, key));
                    }
                }
            }
        }
    }

    let after_accts: HashMap<Address, Option<AcctFields>> = touched_addrs
        .iter()
        .map(|addr| {
            (
                *addr,
                cur.state
                    .get(addr)
                    .and_then(|a| a.info.as_ref().map(acct_fields)),
            )
        })
        .collect();
    let after_slots: HashMap<(Address, U256), U256> = touched_slots
        .iter()
        .map(|(addr, key)| {
            let v = cur
                .state
                .get(addr)
                .and_then(|a| a.storage.get(key))
                .map(|s| s.present_value)
                .unwrap_or(U256::ZERO);
            ((*addr, *key), v)
        })
        .collect();

    eyre::ensure!(cur.revert_latest(), "cv-delta: revert_latest returned false");

    Ok(encode_delta(
        &touched_addrs,
        &touched_slots,
        |addr| bundle_acct_or_original(cur, aggregate, addr),
        |addr| after_accts.get(addr).cloned().flatten(),
        |addr, key| bundle_slot_or_original(cur, aggregate, addr, key),
        |addr, key| after_slots.get(&(*addr, *key)).copied().unwrap_or(U256::ZERO),
        aggregate,
        stats,
    ))
}

/// Per-field account and slot changes between two boundaries. A field is
/// emitted only when it actually moved: the reader treats an absent field
/// as "unchanged in this block" and resolves it from its base, so emitting
/// an unchanged pair would be redundant, and emitting a guess would be
/// wrong.
#[allow(clippy::too_many_arguments)]
fn encode_delta(
    touched_addrs: &BTreeSet<Address>,
    touched_slots: &BTreeSet<(Address, U256)>,
    pre_acct: impl Fn(&Address) -> Option<AcctFields>,
    post_acct: impl Fn(&Address) -> Option<AcctFields>,
    pre_slot: impl Fn(&Address, &U256) -> U256,
    post_slot: impl Fn(&Address, &U256) -> U256,
    aggregate: &BundleState,
    stats: &mut Stats,
) -> Value {
    let mut accounts = Vec::new();
    let mut needed_code: BTreeMap<B256, Bytes> = BTreeMap::new();
    for addr in touched_addrs {
        let after = post_acct(addr);
        let before = pre_acct(addr);
        if before == after {
            continue;
        }
        let mut entry = json!({
            "addr": format!("{addr:#x}"),
            "exists": [before.is_some(), after.is_some()],
        });
        let b = before.clone().unwrap_or(EMPTY_FIELDS);
        let a = after.clone().unwrap_or(EMPTY_FIELDS);
        if b.balance != a.balance {
            entry["balance"] = json!([hex_u256(b.balance), hex_u256(a.balance)]);
        }
        if b.nonce != a.nonce {
            entry["nonce"] = json!([b.nonce, a.nonce]);
        }
        if b.code_hash != a.code_hash {
            entry["code_hash"] =
                json!([format!("{:#x}", b.code_hash), format!("{:#x}", a.code_hash)]);
            for h in [b.code_hash, a.code_hash] {
                if let Some(bc) = aggregate.contracts.get(&h) {
                    needed_code.insert(h, Bytes::copy_from_slice(bc.original_byte_slice()));
                }
            }
        }
        accounts.push(entry);
        stats.accounts += 1;
    }

    let mut by_addr: BTreeMap<Address, Vec<Value>> = BTreeMap::new();
    for (addr, key) in touched_slots {
        let after = post_slot(addr, key);
        let before = pre_slot(addr, key);
        if before == after {
            continue;
        }
        by_addr.entry(*addr).or_default().push(json!({
            "key": hex_u256(*key),
            "pre": hex_u256(before),
            "post": hex_u256(after),
        }));
        stats.slots += 1;
    }

    stats.code += needed_code.len();
    json!({
        "accounts": accounts,
        "storage": by_addr.into_iter().map(|(addr, slots)| json!({
            "addr": format!("{addr:#x}"),
            "slots": slots,
        })).collect::<Vec<_>>(),
        "code": needed_code.into_iter().map(|(hash, code)| json!({
            "hash": format!("{hash:#x}"),
            "code": format!("0x{}", hex_bytes(&code)),
        })).collect::<Vec<_>>(),
    })
}

/// A non-existent account reads as zero balance, zero nonce and empty
/// code. That is the EVM's definition, not a stand-in value.
const EMPTY_FIELDS: AcctFields = AcctFields {
    balance: U256::ZERO,
    nonce: 0,
    code_hash: KECCAK_EMPTY,
};

/// A reorg marker. The reader rewinds to `first - 1` and re-tails; it does
/// not need undo values, because every block from `first` onward will be
/// republished and re-applied in order.
fn write_revert(dir: &Path, chain: &Chain<EthPrimitives>) -> eyre::Result<usize> {
    let range = chain.range();
    let record = json!({
        "v": WIRE_V,
        "kind": "revert",
        "block": *range.end(),
        "first": *range.start(),
        "hash": format!("{:#x}", chain.tip().hash()),
        "parent": format!("{:#x}", chain.tip().header().parent_hash),
        "ts": chain.tip().header().timestamp,
        "src": "exex",
        "emit_unix": now_unix(),
        "header": {
            "gas_limit": chain.tip().header().gas_limit,
            "basefee": chain.tip().header().base_fee_per_gas.unwrap_or(0),
            "prevrandao": format!("{:#x}", chain.tip().header().mix_hash),
            "beneficiary": format!("{:#x}", chain.tip().header().beneficiary),
        },
        "delta": {"accounts": [], "storage": [], "code": []},
    });
    write_spool(dir, &format!("cvsd~v1~blk~{:012}.json", *range.start()), &record)
}

/// Atomic publish: temp file, fsync, rename. The uploader only ever sees
/// whole segments. The file name encodes the object key with `/` written
/// as `~`, so the uploader needs no knowledge of the key layout.
fn write_spool(dir: &Path, name: &str, record: &Value) -> eyre::Result<usize> {
    let body = serde_json::to_vec(record)?;
    let tmp = dir.join(format!(".tmp-{name}"));
    std::fs::write(&tmp, &body)?;
    let f = std::fs::File::open(&tmp)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, dir.join(name))?;
    Ok(body.len())
}

fn hex_u256(v: U256) -> String {
    format!("{v:#x}")
}

fn hex_bytes(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reth_revm::{
        bytecode::Bytecode,
        db::{
            states::{bundle_state::BundleRetention, AccountStatus, StorageSlot},
            StorageWithOriginalValues, TransitionAccount, TransitionState,
        },
        state::AccountInfo,
    };

    fn acct(nonce: u64, balance: u64, code_hash: B256) -> AccountInfo {
        AccountInfo {
            balance: U256::from(balance),
            nonce,
            code_hash,
            code: None,
            account_id: None,
        }
    }

    fn slot(orig: u64, present: u64) -> StorageSlot {
        StorageSlot::new_changed(U256::from(orig), U256::from(present))
    }

    fn slots_map<const N: usize>(items: [(U256, StorageSlot); N]) -> StorageWithOriginalValues {
        items.into_iter().collect()
    }

    fn reference_block_deltas(aggregate: &BundleState, blocks: usize) -> Vec<Value> {
        let mut orig_accts = HashMap::new();
        let mut orig_slots = HashMap::new();
        for (addr, a) in &aggregate.state {
            orig_accts.insert(*addr, a.original_info.as_ref().map(acct_fields));
            for (k, s) in &a.storage {
                orig_slots.insert((*addr, *k), s.previous_or_original_value);
            }
        }
        let mut out = Vec::with_capacity(blocks);
        for idx in 0..blocks {
            let mut at_n = aggregate.clone();
            at_n.revert(blocks - 1 - idx);
            let prev = if idx == 0 {
                None
            } else {
                let mut at_prev = aggregate.clone();
                at_prev.revert(blocks - idx);
                Some(at_prev)
            };
            let mut addrs = BTreeSet::new();
            let mut slots = BTreeSet::new();
            for (addr, a) in &at_n.state {
                addrs.insert(*addr);
                for &k in a.storage.keys() {
                    slots.insert((*addr, k));
                }
            }
            let mut stats = Stats::default();
            let v = encode_delta(
                &addrs,
                &slots,
                |addr| match &prev {
                    Some(p) => p.state.get(addr).map_or_else(
                        || orig_accts.get(addr).cloned().flatten(),
                        |a| a.info.as_ref().map(acct_fields),
                    ),
                    None => orig_accts.get(addr).cloned().flatten(),
                },
                |addr| at_n.state.get(addr).and_then(|a| a.info.as_ref().map(acct_fields)),
                |addr, key| {
                    prev.as_ref()
                        .and_then(|p| p.state.get(addr))
                        .and_then(|a| a.storage.get(key))
                        .map(|s| s.present_value)
                        .unwrap_or_else(|| orig_slots.get(&(*addr, *key)).copied().unwrap_or(U256::ZERO))
                },
                |addr, key| {
                    at_n.state
                        .get(addr)
                        .and_then(|a| a.storage.get(key))
                        .map(|s| s.present_value)
                        .unwrap_or(U256::ZERO)
                },
                aggregate,
                &mut stats,
            );
            out.push(v);
        }
        out
    }

    #[test]
    fn linear_revert_matches_reference_and_scales_linearly() {
        let a1 = Address::repeat_byte(0x11);
        let a2 = Address::repeat_byte(0x22);
        let a3 = Address::repeat_byte(0x33);
        let a4 = Address::repeat_byte(0x44);
        let s1 = U256::from(1);
        let s2 = U256::from(2);
        let code_bytes = Bytes::from_static(&[0x60, 0x00, 0x60, 0x00, 0xf3]);
        let code_hash = revm_primitives::keccak256(&code_bytes);

        let mut bundle = BundleState::default();
        bundle.contracts.insert(code_hash, Bytecode::new_raw(code_bytes));

        let mut t0 = TransitionState::default();
        t0.transitions.insert(
            a1,
            TransitionAccount {
                info: Some(acct(2, 500, KECCAK_EMPTY)),
                status: AccountStatus::Changed,
                previous_info: Some(acct(1, 1000, KECCAK_EMPTY)),
                previous_status: AccountStatus::Loaded,
                storage: slots_map([(s1, slot(10, 20))]),
                storage_was_destroyed: false,
            },
        );
        t0.transitions.insert(
            a2,
            TransitionAccount {
                info: Some(acct(1, 0, code_hash)),
                status: AccountStatus::InMemoryChange,
                previous_info: None,
                previous_status: AccountStatus::LoadedNotExisting,
                storage: slots_map([(s1, slot(0, 77)), (s2, slot(0, 88))]),
                storage_was_destroyed: false,
            },
        );
        bundle.apply_transitions_and_create_reverts(t0, BundleRetention::Reverts);
        bundle.apply_transitions_and_create_reverts(
            TransitionState::default(),
            BundleRetention::Reverts,
        );

        let mut t2 = TransitionState::default();
        t2.transitions.insert(
            a1,
            TransitionAccount {
                info: Some(acct(3, 400, KECCAK_EMPTY)),
                status: AccountStatus::Changed,
                previous_info: Some(acct(2, 500, KECCAK_EMPTY)),
                previous_status: AccountStatus::Changed,
                storage: slots_map([(s1, slot(20, 10))]),
                storage_was_destroyed: false,
            },
        );
        t2.transitions.insert(
            a2,
            TransitionAccount {
                info: Some(acct(1, 0, code_hash)),
                status: AccountStatus::InMemoryChange,
                previous_info: Some(acct(1, 0, code_hash)),
                previous_status: AccountStatus::InMemoryChange,
                storage: slots_map([(s2, slot(88, 0))]),
                storage_was_destroyed: false,
            },
        );
        bundle.apply_transitions_and_create_reverts(t2, BundleRetention::Reverts);

        let mut t3 = TransitionState::default();
        t3.transitions.insert(
            a4,
            TransitionAccount {
                info: Some(acct(0, 123, KECCAK_EMPTY)),
                status: AccountStatus::InMemoryChange,
                previous_info: None,
                previous_status: AccountStatus::LoadedNotExisting,
                storage: slots_map([(s1, slot(0, 999))]),
                storage_was_destroyed: false,
            },
        );
        t3.transitions.insert(
            a1,
            TransitionAccount {
                info: Some(acct(4, 300, KECCAK_EMPTY)),
                status: AccountStatus::Changed,
                previous_info: Some(acct(3, 400, KECCAK_EMPTY)),
                previous_status: AccountStatus::Changed,
                storage: slots_map([(s1, slot(10, 55))]),
                storage_was_destroyed: false,
            },
        );
        bundle.apply_transitions_and_create_reverts(t3, BundleRetention::Reverts);

        let blocks = 4usize;
        let expected = reference_block_deltas(&bundle, blocks);
        let mut cur = bundle.clone();
        let mut got_rev = Vec::with_capacity(blocks);
        for _ in (0..blocks).rev() {
            let mut stats = Stats::default();
            got_rev.push(step_revert_delta(&mut cur, &bundle, &mut stats).unwrap());
        }
        got_rev.reverse();
        for idx in 0..blocks {
            assert_eq!(got_rev[idx], expected[idx], "block {idx} delta mismatch");
        }

        // Destroy case: a3 modified in block 0 and destroyed in block 1.
        let mut d_bundle = BundleState::default();
        let mut dt0 = TransitionState::default();
        dt0.transitions.insert(
            a3,
            TransitionAccount {
                info: Some(acct(5, 999, KECCAK_EMPTY)),
                status: AccountStatus::Changed,
                previous_info: Some(acct(5, 999, KECCAK_EMPTY)),
                previous_status: AccountStatus::Loaded,
                storage: slots_map([(s1, slot(42, 99))]),
                storage_was_destroyed: false,
            },
        );
        d_bundle.apply_transitions_and_create_reverts(dt0, BundleRetention::Reverts);
        let mut dt1 = TransitionState::default();
        dt1.transitions.insert(
            a3,
            TransitionAccount {
                info: None,
                status: AccountStatus::Destroyed,
                previous_info: Some(acct(5, 999, KECCAK_EMPTY)),
                previous_status: AccountStatus::Changed,
                storage: StorageWithOriginalValues::default(),
                storage_was_destroyed: true,
            },
        );
        d_bundle.apply_transitions_and_create_reverts(dt1, BundleRetention::Reverts);
        let mut d_cur = d_bundle.clone();
        let mut st = Stats::default();
        let d1 = step_revert_delta(&mut d_cur, &d_bundle, &mut st).unwrap();
        let d0 = step_revert_delta(&mut d_cur, &d_bundle, &mut st).unwrap();
        assert_eq!(d0["storage"][0]["slots"][0], json!({"key": "0x1", "pre": "0x2a", "post": "0x63"}));
        assert_eq!(d1["accounts"][0]["exists"], json!([true, false]));
        assert_eq!(d1["storage"][0]["slots"][0], json!({"key": "0x1", "pre": "0x63", "post": "0x0"}));

        let mut big = BundleState::default();
        for b in 0..500u64 {
            let mut tb = TransitionState::default();
            for j in 0..20u64 {
                let mut bytes = [0u8; 20];
                bytes[..8].copy_from_slice(&(b * 20 + j).to_be_bytes());
                tb.transitions.insert(
                    Address::from(bytes),
                    TransitionAccount {
                        info: Some(acct(1, b + j + 1, KECCAK_EMPTY)),
                        status: AccountStatus::InMemoryChange,
                        previous_info: None,
                        previous_status: AccountStatus::LoadedNotExisting,
                        storage: slots_map([(U256::from(j), slot(0, b + 1))]),
                        storage_was_destroyed: false,
                    },
                );
            }
            big.apply_transitions_and_create_reverts(tb, BundleRetention::Reverts);
        }
        let started = Instant::now();
        let mut cur = big.clone();
        let (mut total_accts, mut total_slots) = (0usize, 0usize);
        for _ in 0..500usize {
            let mut stats = Stats::default();
            let _ = step_revert_delta(&mut cur, &big, &mut stats).unwrap();
            total_accts += stats.accounts;
            total_slots += stats.slots;
        }
        assert_eq!(total_accts, 10_000);
        assert_eq!(total_slots, 10_000);
        assert!(started.elapsed().as_secs() < 5, "took {:?}", started.elapsed());
    }
}
