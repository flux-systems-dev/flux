//! Off-core linearizable concurrent visibility index (`ShardVisibilityIndex`).
//!
//! Maintained per shard behind `Arc<RwLock<ShardVisibilityIndex>>` on `ShardEdgeHandle`.
//! The single-threaded shard actor flushes dirty keys in one short write-lock batch BEFORE
//! delivering committed RPC replies (guaranteeing 100% read-your-own-writes linearizability
//! and never exposing uncommitted clustered writes). gRPC `ListWorkflowExecutions`,
//! `CountWorkflowExecutions`, `ListOpenWorkflowExecutions`, `ListClosedWorkflowExecutions`,
//! and `ScanWorkflowExecutions` read directly under a shared read lock without ever blocking
//! the shard actor thread.

#![allow(clippy::result_large_err)]

use crate::edge::visibility_filter::{
    evaluate_compiled_visibility_query, CompiledVisibilityQuery, ALL_STATUS_MASK,
};
use crate::temporal_proto::WorkflowExecutionInfo;
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use tonic::Status;

pub(crate) const STATUS_BUCKET_COUNT: usize = 10;

#[inline]
pub(crate) fn status_to_bucket_idx(status: i32) -> usize {
    if (0..STATUS_BUCKET_COUNT as i32).contains(&status) {
        status as usize
    } else {
        0
    }
}

/// Canonical Temporal status string used in `CountWorkflowExecutions` `GROUP BY ExecutionStatus`.
#[inline]
pub fn status_code_label(code: i32) -> &'static str {
    match code {
        1 => "Running",
        2 => "Completed",
        3 => "Failed",
        4 => "Canceled",
        5 => "Terminated",
        6 => "ContinuedAsNew",
        7 => "TimedOut",
        8 => "Paused",
        _ => "Unspecified",
    }
}

/// Namespace bucket key. Almost all entries belong to `Named(normalized_namespace)`;
/// `Unattributed(ns_id)` preserves exact parity with `ListShardWorkflows` if a raw slot
/// exists without a `WorkflowMeta` record.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum VisBucketKey {
    Named(String),
    Unattributed(u32),
}

/// Single batched mutation applied to `ShardVisibilityIndex` under one write lock.
pub(crate) enum VisBatchOp {
    Upsert {
        bucket: VisBucketKey,
        key: (u128, u32),
        sort_ms: u64,
        wf_id: String,
        status: i32,
        info: Arc<WorkflowExecutionInfo>,
    },
    Remove {
        key: (u128, u32),
    },
}

type SortKey = (Reverse<u64>, String, (u128, u32));

struct IndexedEntry {
    sort_ms: u64,
    wf_id: String,
    status: i32,
    info: Arc<WorkflowExecutionInfo>,
}

struct NsVisBucket {
    entries: HashMap<(u128, u32), IndexedEntry>,
    by_start_desc: BTreeSet<SortKey>,
    by_status: [BTreeSet<SortKey>; STATUS_BUCKET_COUNT],
    status_counts: [i64; STATUS_BUCKET_COUNT],
    total_count: i64,
}

impl Default for NsVisBucket {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            by_start_desc: BTreeSet::new(),
            by_status: std::array::from_fn(|_| BTreeSet::new()),
            status_counts: [0; STATUS_BUCKET_COUNT],
            total_count: 0,
        }
    }
}

impl NsVisBucket {
    #[inline]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn upsert(
        &mut self,
        key: (u128, u32),
        sort_ms: u64,
        wf_id: String,
        status: i32,
        info: Arc<WorkflowExecutionInfo>,
    ) {
        let new_st_idx = status_to_bucket_idx(status);
        if let Some(existing) = self.entries.get_mut(&key) {
            if existing.sort_ms == sort_ms
                && existing.status == status
                && existing.wf_id == wf_id
            {
                existing.info = info;
                return;
            }
            let old_st_idx = status_to_bucket_idx(existing.status);
            let old_sort_key = (Reverse(existing.sort_ms), existing.wf_id.clone(), key);
            self.by_start_desc.remove(&old_sort_key);
            self.by_status[old_st_idx].remove(&old_sort_key);
            self.status_counts[old_st_idx] -= 1;

            let new_sort_key = (Reverse(sort_ms), wf_id.clone(), key);
            self.by_start_desc.insert(new_sort_key.clone());
            self.by_status[new_st_idx].insert(new_sort_key);
            self.status_counts[new_st_idx] += 1;

            existing.sort_ms = sort_ms;
            existing.wf_id = wf_id;
            existing.status = status;
            existing.info = info;
            return;
        }

        let new_sort_key = (Reverse(sort_ms), wf_id.clone(), key);
        self.by_start_desc.insert(new_sort_key.clone());
        self.by_status[new_st_idx].insert(new_sort_key);
        self.status_counts[new_st_idx] += 1;
        self.total_count += 1;
        self.entries.insert(
            key,
            IndexedEntry {
                sort_ms,
                wf_id,
                status,
                info,
            },
        );
    }

    fn remove(&mut self, key: (u128, u32)) -> bool {
        let Some(existing) = self.entries.remove(&key) else {
            return false;
        };
        let old_st_idx = status_to_bucket_idx(existing.status);
        let old_sort_key = (Reverse(existing.sort_ms), existing.wf_id, key);
        self.by_start_desc.remove(&old_sort_key);
        self.by_status[old_st_idx].remove(&old_sort_key);
        self.status_counts[old_st_idx] -= 1;
        self.total_count -= 1;
        true
    }

    /// Visits matching entries in exact default order `(sort_ms DESC, wf_id ASC, key ASC)`.
    /// Stops immediately when `visitor` returns `Ok(false)`.
    fn visit_default_order<F>(
        &self,
        compiled: Option<&CompiledVisibilityQuery>,
        mut visitor: F,
    ) -> Result<(), Status>
    where
        F: FnMut(&IndexedEntry) -> Result<bool, Status>,
    {
        let exact_mask = compiled
            .map(|c| c.exact_status_mask())
            .unwrap_or(Some(ALL_STATUS_MASK));
        let upper_mask = exact_mask.unwrap_or_else(|| {
            compiled
                .map(|c| c.upper_bound_status_mask())
                .unwrap_or(ALL_STATUS_MASK)
        });
        if upper_mask == 0 || self.entries.is_empty() {
            return Ok(());
        }

        let mask_ones = upper_mask.count_ones();
        if mask_ones == 1 {
            let st_idx = upper_mask.trailing_zeros() as usize;
            let set = &self.by_status[st_idx];
            for &(_, _, key) in set.iter() {
                let Some(entry) = self.entries.get(&key) else {
                    continue;
                };
                if exact_mask.is_none()
                    && !evaluate_compiled_visibility_query(&entry.info, compiled)?
                {
                    continue;
                }
                if !visitor(entry)? {
                    break;
                }
            }
            return Ok(());
        }

        if mask_ones <= 3 {
            let mut iters: [Option<std::iter::Peekable<std::collections::btree_set::Iter<'_, SortKey>>>; 3] =
                [None, None, None];
            let mut n = 0usize;
            for st_idx in 0..STATUS_BUCKET_COUNT {
                if (upper_mask & (1u16 << st_idx)) != 0 && !self.by_status[st_idx].is_empty() {
                    iters[n] = Some(self.by_status[st_idx].iter().peekable());
                    n += 1;
                }
            }
            if n == 0 {
                return Ok(());
            }
            loop {
                let mut best_slot: Option<usize> = None;
                let mut best_key: Option<&SortKey> = None;
                for (slot_idx, it_opt) in iters.iter_mut().take(n).enumerate() {
                    if let Some(it) = it_opt.as_mut() {
                        if let Some(&cand) = it.peek() {
                            if best_key.is_none_or(|cur| cand < cur) {
                                best_key = Some(cand);
                                best_slot = Some(slot_idx);
                            }
                        }
                    }
                }
                let Some(slot_idx) = best_slot else {
                    break;
                };
                let next_sk = iters[slot_idx].as_mut().unwrap().next().unwrap();
                let key = next_sk.2;
                let Some(entry) = self.entries.get(&key) else {
                    continue;
                };
                if exact_mask.is_none()
                    && !evaluate_compiled_visibility_query(&entry.info, compiled)?
                {
                    continue;
                }
                if !visitor(entry)? {
                    break;
                }
            }
            return Ok(());
        }

        let check_mask = upper_mask != ALL_STATUS_MASK;
        for &(_, _, key) in self.by_start_desc.iter() {
            let Some(entry) = self.entries.get(&key) else {
                continue;
            };
            if check_mask && (upper_mask & (1u16 << status_to_bucket_idx(entry.status))) == 0 {
                continue;
            }
            if exact_mask.is_none()
                && !evaluate_compiled_visibility_query(&entry.info, compiled)?
            {
                continue;
            }
            if !visitor(entry)? {
                break;
            }
        }
        Ok(())
    }

    fn count_into(
        &self,
        compiled: Option<&CompiledVisibilityQuery>,
        total: &mut i64,
        by_status: &mut [i64; STATUS_BUCKET_COUNT],
    ) -> Result<(), Status> {
        let exact_mask = compiled
            .map(|c| c.exact_status_mask())
            .unwrap_or(Some(ALL_STATUS_MASK));
        if let Some(mask) = exact_mask {
            if mask == ALL_STATUS_MASK {
                *total += self.total_count;
                for (dst, &src) in by_status.iter_mut().zip(self.status_counts.iter()) {
                    *dst += src;
                }
                return Ok(());
            }
            for st_idx in 0..STATUS_BUCKET_COUNT {
                if (mask & (1u16 << st_idx)) != 0 {
                    let c = self.status_counts[st_idx];
                    *total += c;
                    by_status[st_idx] += c;
                }
            }
            return Ok(());
        }

        let upper_mask = compiled
            .map(|c| c.upper_bound_status_mask())
            .unwrap_or(ALL_STATUS_MASK);
        if upper_mask == 0 || self.entries.is_empty() {
            return Ok(());
        }

        if upper_mask.count_ones() <= 3 {
            for st_idx in 0..STATUS_BUCKET_COUNT {
                if (upper_mask & (1u16 << st_idx)) == 0 {
                    continue;
                }
                for &(_, _, key) in self.by_status[st_idx].iter() {
                    let Some(entry) = self.entries.get(&key) else {
                        continue;
                    };
                    if evaluate_compiled_visibility_query(&entry.info, compiled)? {
                        *total += 1;
                        by_status[st_idx] += 1;
                    }
                }
            }
            return Ok(());
        }

        let check_mask = upper_mask != ALL_STATUS_MASK;
        for entry in self.entries.values() {
            let st_idx = status_to_bucket_idx(entry.status);
            if check_mask && (upper_mask & (1u16 << st_idx)) == 0 {
                continue;
            }
            if evaluate_compiled_visibility_query(&entry.info, compiled)? {
                *total += 1;
                by_status[st_idx] += 1;
            }
        }
        Ok(())
    }
}

/// Per-shard concurrent visibility index partitioned by normalized namespace.
#[derive(Default)]
pub struct ShardVisibilityIndex {
    namespaces: HashMap<String, NsVisBucket>,
    unattributed: HashMap<u32, NsVisBucket>,
    key_to_bucket: HashMap<(u128, u32), VisBucketKey>,
}

impl ShardVisibilityIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn total_entries(&self) -> usize {
        self.key_to_bucket.len()
    }

    fn remove_from_bucket(&mut self, bucket_key: &VisBucketKey, key: (u128, u32)) {
        match bucket_key {
            VisBucketKey::Named(ns) => {
                if let Some(bucket) = self.namespaces.get_mut(ns) {
                    bucket.remove(key);
                    if bucket.is_empty() {
                        self.namespaces.remove(ns);
                    }
                }
            }
            VisBucketKey::Unattributed(ns_id) => {
                if let Some(bucket) = self.unattributed.get_mut(ns_id) {
                    bucket.remove(key);
                    if bucket.is_empty() {
                        self.unattributed.remove(ns_id);
                    }
                }
            }
        }
    }

    pub(crate) fn upsert_entry(
        &mut self,
        bucket_key: VisBucketKey,
        key: (u128, u32),
        sort_ms: u64,
        wf_id: String,
        status: i32,
        info: Arc<WorkflowExecutionInfo>,
    ) {
        if let Some(prev_bucket) = self.key_to_bucket.get(&key) {
            if prev_bucket != &bucket_key {
                let prev_owned = prev_bucket.clone();
                self.remove_from_bucket(&prev_owned, key);
                self.key_to_bucket.insert(key, bucket_key.clone());
            }
        } else {
            self.key_to_bucket.insert(key, bucket_key.clone());
        }
        match bucket_key {
            VisBucketKey::Named(ns) => {
                self.namespaces
                    .entry(ns)
                    .or_default()
                    .upsert(key, sort_ms, wf_id, status, info);
            }
            VisBucketKey::Unattributed(ns_id) => {
                self.unattributed
                    .entry(ns_id)
                    .or_default()
                    .upsert(key, sort_ms, wf_id, status, info);
            }
        }
    }

    pub(crate) fn remove_entry(&mut self, key: (u128, u32)) {
        if let Some(prev_bucket) = self.key_to_bucket.remove(&key) {
            self.remove_from_bucket(&prev_bucket, key);
        }
    }

    pub(crate) fn apply_batch(&mut self, ops: Vec<VisBatchOp>) {
        for op in ops {
            match op {
                VisBatchOp::Upsert {
                    bucket,
                    key,
                    sort_ms,
                    wf_id,
                    status,
                    info,
                } => self.upsert_entry(bucket, key, sort_ms, wf_id, status, info),
                VisBatchOp::Remove { key } => self.remove_entry(key),
            }
        }
    }

    /// O(1) count for empty / pure `ExecutionStatus` queries (with or without `GROUP BY ExecutionStatus`),
    /// and zero-protobuf-clone shared-read scan for arbitrary filter expressions.
    pub(crate) fn count(
        &self,
        ns_norm: &str,
        ns_id: u32,
        compiled: Option<&CompiledVisibilityQuery>,
    ) -> Result<(i64, [i64; STATUS_BUCKET_COUNT]), Status> {
        let mut total = 0i64;
        let mut by_status = [0i64; STATUS_BUCKET_COUNT];
        if let Some(bucket) = self.namespaces.get(ns_norm) {
            bucket.count_into(compiled, &mut total, &mut by_status)?;
        }
        if !self.unattributed.is_empty() {
            if let Some(bucket) = self.unattributed.get(&ns_id) {
                bucket.count_into(compiled, &mut total, &mut by_status)?;
            }
        }
        Ok((total, by_status))
    }

    /// Single-shard fast path when there is no custom `ORDER BY`.
    /// Stops immediately after finding `offset + page_size + 1` matches — `O(offset + page_size)`
    /// and clones ONLY the returned page's `WorkflowExecutionInfo`s.
    pub(crate) fn list_page_single_shard(
        &self,
        ns_norm: &str,
        ns_id: u32,
        compiled: Option<&CompiledVisibilityQuery>,
        offset: usize,
        page_size: usize,
    ) -> Result<(Vec<WorkflowExecutionInfo>, bool), Status> {
        if self.unattributed.get(&ns_id).is_none() {
            let Some(bucket) = self.namespaces.get(ns_norm) else {
                return Ok((Vec::new(), false));
            };
            let mut executions = Vec::with_capacity(page_size.min(bucket.entries.len()));
            let mut matched = 0usize;
            let mut has_more = false;
            bucket.visit_default_order(compiled, |entry| {
                if matched < offset {
                    matched += 1;
                    return Ok(true);
                }
                if executions.len() < page_size {
                    executions.push((*entry.info).clone());
                    matched += 1;
                    Ok(true)
                } else {
                    has_more = true;
                    Ok(false)
                }
            })?;
            return Ok((executions, has_more));
        }

        let needed = offset.saturating_add(page_size).saturating_add(1);
        let items = self.list_default_order(ns_norm, ns_id, compiled, needed)?;
        let total = items.len();
        let slice_start = offset.min(total);
        let slice_end = slice_start.saturating_add(page_size).min(total);
        let has_more = slice_end < total;
        let executions = items[slice_start..slice_end]
            .iter()
            .map(|(_, info)| (**info).clone())
            .collect();
        Ok((executions, has_more))
    }

    /// Returns up to `limit` matching `(sort_ms, Arc<WorkflowExecutionInfo>)` entries in exact
    /// default order `(sort_ms DESC, wf_id ASC)`. Used for multi-shard pagination without custom `ORDER BY`.
    pub(crate) fn list_default_order(
        &self,
        ns_norm: &str,
        ns_id: u32,
        compiled: Option<&CompiledVisibilityQuery>,
        limit: usize,
    ) -> Result<Vec<(u64, Arc<WorkflowExecutionInfo>)>, Status> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        if let Some(bucket) = self.namespaces.get(ns_norm) {
            out.reserve(limit.min(bucket.entries.len()));
            bucket.visit_default_order(compiled, |entry| {
                out.push((entry.sort_ms, Arc::clone(&entry.info)));
                Ok(out.len() < limit)
            })?;
        }
        if !self.unattributed.is_empty() {
            if let Some(bucket) = self.unattributed.get(&ns_id) {
                let mut extra = Vec::new();
                bucket.visit_default_order(compiled, |entry| {
                    extra.push((entry.sort_ms, Arc::clone(&entry.info)));
                    Ok(extra.len() < limit)
                })?;
                if !extra.is_empty() {
                    out.append(&mut extra);
                    sort_default_arc_items(&mut out);
                    out.truncate(limit);
                }
            }
        }
        Ok(out)
    }

    /// Collects all matching `(sort_ms, Arc<WorkflowExecutionInfo>)` in default order for
    /// custom `ORDER BY` sorting (cheap `Arc::clone` only; caller drops the read lock before sorting).
    pub(crate) fn list_all_for_custom_order(
        &self,
        ns_norm: &str,
        ns_id: u32,
        compiled: Option<&CompiledVisibilityQuery>,
    ) -> Result<Vec<(u64, Arc<WorkflowExecutionInfo>)>, Status> {
        let mut out = Vec::new();
        if let Some(bucket) = self.namespaces.get(ns_norm) {
            bucket.visit_default_order(compiled, |entry| {
                out.push((entry.sort_ms, Arc::clone(&entry.info)));
                Ok(true)
            })?;
        }
        if !self.unattributed.is_empty() {
            if let Some(bucket) = self.unattributed.get(&ns_id) {
                let mut extra = Vec::new();
                bucket.visit_default_order(compiled, |entry| {
                    extra.push((entry.sort_ms, Arc::clone(&entry.info)));
                    Ok(true)
                })?;
                if !extra.is_empty() {
                    out.append(&mut extra);
                    sort_default_arc_items(&mut out);
                }
            }
        }
        Ok(out)
    }
}

/// Default Temporal visibility order: `sort_ms DESC`, then `WorkflowId ASC`.
#[inline]
pub(crate) fn sort_default_arc_items(items: &mut [(u64, Arc<WorkflowExecutionInfo>)]) {
    items.sort_by(|a, b| {
        b.0.cmp(&a.0).then_with(|| {
            let wa = a
                .1
                .execution
                .as_ref()
                .map(|e| e.workflow_id.as_str())
                .unwrap_or("");
            let wb = b
                .1
                .execution
                .as_ref()
                .map(|e| e.workflow_id.as_str())
                .unwrap_or("");
            wa.cmp(wb)
        })
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge::visibility_filter::{
        apply_order_by_compiled_arc, compile_visibility_query,
    };
    use crate::temporal_proto::*;

    fn mk_info(wf_id: &str, status: i32, start_ms: u64, wf_type: &str) -> WorkflowExecutionInfo {
        WorkflowExecutionInfo {
            execution: Some(WorkflowExecution {
                workflow_id: wf_id.to_string(),
                run_id: format!("run-{wf_id}"),
            }),
            r#type: Some(WorkflowType {
                name: wf_type.to_string(),
            }),
            start_time: Some(ProtoTimestamp::from_epoch_millis(start_ms)),
            status,
            task_queue: "tq-default".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn shard_visibility_index_o1_count_and_page_ordering_and_updates() {
        let mut idx = ShardVisibilityIndex::new();
        for i in 0..500u64 {
            let status = match i % 5 {
                0 => WORKFLOW_EXECUTION_STATUS_RUNNING,
                1 => WORKFLOW_EXECUTION_STATUS_COMPLETED,
                2 => WORKFLOW_EXECUTION_STATUS_FAILED,
                3 => WORKFLOW_EXECUTION_STATUS_TERMINATED,
                _ => WORKFLOW_EXECUTION_STATUS_PAUSED,
            };
            let wf_id = format!("wf-{i:04}");
            let start_ms = 1_000_000 + i * 10;
            let info = Arc::new(mk_info(&wf_id, status, start_ms, if i % 2 == 0 { "TypeA" } else { "TypeB" }));
            idx.upsert_entry(
                VisBucketKey::Named("default".to_string()),
                (i as u128 + 1, 0),
                start_ms,
                wf_id,
                status,
                info,
            );
        }

        // Empty count (O(1))
        let (total, by_st) = idx.count("default", 1, None).unwrap();
        assert_eq!(total, 500);
        assert_eq!(by_st[WORKFLOW_EXECUTION_STATUS_RUNNING as usize], 100);
        assert_eq!(by_st[WORKFLOW_EXECUTION_STATUS_COMPLETED as usize], 100);
        assert_eq!(by_st[WORKFLOW_EXECUTION_STATUS_FAILED as usize], 100);
        assert_eq!(by_st[WORKFLOW_EXECUTION_STATUS_TERMINATED as usize], 100);
        assert_eq!(by_st[WORKFLOW_EXECUTION_STATUS_PAUSED as usize], 100);

        // Single-status count (O(1))
        let q_run = compile_visibility_query("ExecutionStatus = 'Running'").unwrap();
        assert!(q_run.as_ref().unwrap().exact_status_mask().is_some());
        let (run_cnt, _) = idx.count("default", 1, q_run.as_ref()).unwrap();
        assert_eq!(run_cnt, 100);

        // Open query (Running OR Paused -> O(1) count, 2-way BTreeSet merge on list)
        let q_open =
            compile_visibility_query("(ExecutionStatus = 'Running' OR ExecutionStatus = 'Paused')")
                .unwrap();
        assert!(q_open.as_ref().unwrap().exact_status_mask().is_some());
        let (open_cnt, _) = idx.count("default", 1, q_open.as_ref()).unwrap();
        assert_eq!(open_cnt, 200);
        let (open_page, has_more) = idx
            .list_page_single_shard("default", 1, q_open.as_ref(), 0, 5)
            .unwrap();
        assert!(has_more);
        assert_eq!(open_page.len(), 5);
        let open_ids: Vec<&str> = open_page
            .iter()
            .map(|e| e.execution.as_ref().unwrap().workflow_id.as_str())
            .collect();
        // Newest 5 with i % 5 in {0, 4}: 499 (4), 495 (0), 494 (4), 490 (0), 489 (4)
        assert_eq!(
            open_ids,
            vec!["wf-0499", "wf-0495", "wf-0494", "wf-0490", "wf-0489"]
        );

        // Filtered + status-pruned count
        let q_run_a =
            compile_visibility_query("ExecutionStatus = 'Running' AND WorkflowType = 'TypeA'")
                .unwrap();
        assert!(q_run_a.as_ref().unwrap().exact_status_mask().is_none());
        assert_eq!(
            q_run_a.as_ref().unwrap().upper_bound_status_mask(),
            1u16 << (WORKFLOW_EXECUTION_STATUS_RUNNING as u32)
        );
        let (run_a_cnt, _) = idx.count("default", 1, q_run_a.as_ref()).unwrap();
        assert_eq!(run_a_cnt, 50);

        // Pagination
        let (p1, m1) = idx.list_page_single_shard("default", 1, None, 0, 10).unwrap();
        let (p2, m2) = idx.list_page_single_shard("default", 1, None, 10, 10).unwrap();
        assert!(m1 && m2);
        assert_eq!(p1[0].execution.as_ref().unwrap().workflow_id, "wf-0499");
        assert_eq!(p1[9].execution.as_ref().unwrap().workflow_id, "wf-0490");
        assert_eq!(p2[0].execution.as_ref().unwrap().workflow_id, "wf-0489");

        // Custom ORDER BY ASC
        let q_asc = compile_visibility_query("ExecutionStatus = 'Running' ORDER BY WorkflowId ASC").unwrap();
        let mut all_asc = idx
            .list_all_for_custom_order("default", 1, q_asc.as_ref())
            .unwrap();
        apply_order_by_compiled_arc(q_asc.as_ref(), &mut all_asc).unwrap();
        assert_eq!(all_asc.len(), 100);
        assert_eq!(all_asc[0].1.execution.as_ref().unwrap().workflow_id, "wf-0000");
        assert_eq!(all_asc[99].1.execution.as_ref().unwrap().workflow_id, "wf-0495");

        // Status transition + removal
        let upd_info = Arc::new(mk_info("wf-0495", WORKFLOW_EXECUTION_STATUS_COMPLETED, 1_004_950, "TypeA"));
        idx.upsert_entry(
            VisBucketKey::Named("default".to_string()),
            (496, 0),
            1_004_950,
            "wf-0495".to_string(),
            WORKFLOW_EXECUTION_STATUS_COMPLETED,
            upd_info,
        );
        let (run_cnt2, _) = idx.count("default", 1, q_run.as_ref()).unwrap();
        assert_eq!(run_cnt2, 99);

        idx.remove_entry((496, 0));
        let (total2, _) = idx.count("default", 1, None).unwrap();
        assert_eq!(total2, 499);
    }
}
