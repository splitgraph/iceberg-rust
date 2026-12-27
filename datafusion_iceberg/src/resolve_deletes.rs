//! Granular, in-place resolution of equality deletes.
//!
//! Rewrites only the data files that an equality delete file may affect (lower data sequence
//! number, same partition, overlapping key bounds) and commits one `Overwrite` that swaps them
//! for the rewritten files and drops the now-redundant delete files.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::execution::context::SessionContext;
use futures::TryStreamExt;
use iceberg_rust::{
    spec::{
        manifest::{Content, ManifestEntry, Status},
        util::strip_prefix,
    },
    table::Table,
};

use crate::{
    error::Error,
    table::{write_parquet_data_files, DataFusionTable, DataFusionTableConfigBuilder},
};

/// What a resolution pass found and did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ResolveSummary {
    pub rewritten_data_files: usize,
    pub removed_delete_files: usize,
    pub committed: bool,
}

fn bounds_overlap(data: &ManifestEntry, delete: &ManifestEntry) -> bool {
    let (d, e) = (data.data_file(), delete.data_file());
    let Some(ids) = e.equality_ids() else {
        return true;
    };
    ids.iter().all(|id| {
        // Missing bounds on either side means we cannot prune: assume overlap.
        match (
            d.lower_bounds().as_ref().and_then(|m| m.get(id)),
            d.upper_bounds().as_ref().and_then(|m| m.get(id)),
            e.lower_bounds().as_ref().and_then(|m| m.get(id)),
            e.upper_bounds().as_ref().and_then(|m| m.get(id)),
        ) {
            (Some(dl), Some(du), Some(el), Some(eu)) => dl <= eu && el <= du,
            _ => true,
        }
    })
}

/// Rewrites every data file an equality delete may apply to, then removes the delete files.
pub async fn resolve_equality_deletes(table: &mut Table) -> Result<ResolveSummary, Error> {
    let manifests = table.manifests(None, None).await?;
    // Without delete manifests there is nothing to resolve, and the data files needn't be listed.
    if !manifests
        .iter()
        .any(|m| m.content == iceberg_rust::spec::manifest_list::Content::Deletes)
    {
        return Ok(ResolveSummary::default());
    }
    let entries: Vec<(String, ManifestEntry)> = table
        .datafiles(&manifests, None, (None, None))
        .await?
        .try_collect()
        .await?;

    let live = |e: &ManifestEntry| *e.status() != Status::Deleted;
    let deletes: Vec<_> = entries
        .iter()
        .filter(|(_, e)| live(e) && *e.data_file().content() == Content::EqualityDeletes)
        .collect();
    if deletes.is_empty() {
        return Ok(ResolveSummary::default());
    }

    // Candidates are exact up to bounds pruning: false positives only cost a rewrite.
    let candidates: Vec<_> = entries
        .iter()
        .filter(|(_, d)| live(d) && *d.data_file().content() == Content::Data)
        .filter(|(_, d)| {
            deletes.iter().any(|(_, e)| {
                d.sequence_number().unwrap_or(i64::MIN) < e.sequence_number().unwrap_or(i64::MAX)
                    && d.data_file().partition() == e.data_file().partition()
                    && bounds_overlap(d, e)
            })
        })
        .collect();

    let mut to_overwrite: HashMap<String, Vec<String>> = HashMap::new();
    for (manifest, e) in candidates.iter().chain(deletes.iter()) {
        to_overwrite
            .entry(manifest.clone())
            .or_default()
            .push(e.data_file().file_path().clone());
    }

    let mut new_files = Vec::new();
    if !candidates.is_empty() {
        let allowed: HashSet<String> = candidates
            .iter()
            .map(|(_, e)| strip_prefix(e.data_file().file_path()))
            .collect();
        let config = DataFusionTableConfigBuilder::default()
            .enable_data_file_path_column(false)
            .enable_manifest_file_path_column(false)
            .restrict_data_files(Some(Arc::new(allowed)))
            .build()?;
        let provider = DataFusionTable::new_with_config(
            iceberg_rust::catalog::tabular::Tabular::Table(table.clone()),
            None,
            None,
            None,
            Some(config),
        );
        let ctx = SessionContext::new();
        let df = ctx.read_table(Arc::new(provider))?;
        // Everything may have been deleted: write nothing rather than an empty file.
        if df.clone().limit(0, Some(1))?.count().await? > 0 {
            let task_ctx = Arc::new(df.task_ctx());
            let stream = df.execute_stream().await?;
            new_files = write_parquet_data_files(table, stream, &task_ctx, None).await?;
        }
    }

    let summary = ResolveSummary {
        rewritten_data_files: candidates.len(),
        removed_delete_files: deletes.len(),
        committed: true,
    };
    table
        .new_transaction(None)
        .overwrite(new_files, to_overwrite)
        .commit()
        .await?;
    Ok(summary)
}
