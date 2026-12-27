//! Copy-on-write key deletes: rewrite only the data files that hold the given keys.
//!
//! The caller commits `new_files` with `files_to_overwrite` as one `Overwrite`, so no equality
//! delete file ever becomes visible. The table must not carry equality deletes (resolve them first).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::logical_expr::JoinType;
use datafusion::prelude::{col, lit, DataFrame, SessionContext};
use datafusion::scalar::ScalarValue;
use futures::TryStreamExt;
use iceberg_rust::{
    catalog::tabular::Tabular,
    spec::{
        manifest::{Content, DataFile, ManifestEntry, Status},
        util::strip_prefix,
    },
    table::Table,
};

use crate::{
    error::Error,
    table::{write_parquet_data_files, DataFusionTable, DataFusionTableConfigBuilder},
};

const DATA_FILE_PATH: &str = "__data_file_path";
/// Above this many distinct keys per column the filter falls back to a min/max range.
const MAX_IN_LIST_KEYS: usize = 100_000;

/// Files to write and to remove in order to apply a set of key deletes.
#[derive(Debug, Default)]
pub struct CopyOnWriteDelete {
    pub new_files: Vec<DataFile>,
    /// Manifest path -> data file paths to remove, as `Overwrite` expects.
    pub files_to_overwrite: HashMap<String, Vec<String>>,
}

fn provider(
    table: &Table,
    restrict: Option<HashSet<String>>,
    path_col: bool,
    scan_snapshot: Option<i64>,
) -> Result<Arc<DataFusionTable>, Error> {
    let config = DataFusionTableConfigBuilder::default()
        .enable_data_file_path_column(path_col)
        .enable_manifest_file_path_column(false)
        .restrict_data_files(restrict.map(Arc::new))
        .scan_snapshot(scan_snapshot)
        .build()?;
    Ok(Arc::new(DataFusionTable::new_with_config(
        Tabular::Table(table.clone()),
        None,
        None,
        None,
        Some(config),
    )))
}

async fn is_empty(df: DataFrame) -> Result<bool, Error> {
    Ok(df.limit(0, Some(1))?.count().await? == 0)
}

/// Plans the removal of every row whose `equality_ids` columns match a row of `keys`, from the
/// head of `branch` (main if it is `None` or doesn't exist yet).
pub async fn plan_copy_on_write_delete(
    table: &Table,
    equality_ids: &[i32],
    keys: Vec<RecordBatch>,
    branch: Option<&str>,
) -> Result<CopyOnWriteDelete, Error> {
    if keys.iter().all(|b| b.num_rows() == 0) {
        return Ok(CopyOnWriteDelete::default());
    }
    let scan_snapshot = match branch {
        Some(b) if table.metadata().refs.contains_key(b) => table
            .metadata()
            .current_snapshot(Some(b))?
            .map(|s| *s.snapshot_id()),
        _ => None,
    };
    let schema = table.current_schema()?;
    let names: Vec<String> = equality_ids
        .iter()
        .map(|id| {
            schema
                .fields()
                .iter()
                .find(|f| f.id == *id)
                .map(|f| f.name.clone())
                .ok_or_else(|| {
                    Error::from(iceberg_rust::error::Error::NotFound(format!(
                        "column id {id}"
                    )))
                })
        })
        .collect::<Result<_, _>>()?;
    let renamed = |n: &String| format!("__k_{n}");

    let ctx = SessionContext::new();
    let keys_df = ctx.read_batches(keys)?.select(
        names
            .iter()
            .map(|n| col(n.as_str()).alias(renamed(n)))
            .collect::<Vec<_>>(),
    )?;

    // The keys become an `IN` filter, so manifest statistics prune every file no key can fall into
    // (a binary search over the sorted keys per file). Past a size cap, a min/max range is used.
    let mut bounds = col(names[0].as_str()).is_not_null();
    for n in &names {
        let distinct = keys_df
            .clone()
            .select(vec![col(renamed(n))])?
            .distinct()?
            .collect()
            .await?;
        let mut values = Vec::new();
        for batch in &distinct {
            for row in 0..batch.num_rows() {
                values.push(ScalarValue::try_from_array(batch.column(0), row)?);
            }
        }
        if values.len() <= MAX_IN_LIST_KEYS {
            bounds =
                bounds.and(col(n.as_str()).in_list(values.into_iter().map(lit).collect(), false));
        } else {
            let (lo, hi) = values.iter().fold(
                (None::<&ScalarValue>, None::<&ScalarValue>),
                |(lo, hi), v| {
                    (
                        lo.filter(|l| *l <= v).or(Some(v)),
                        hi.filter(|h| *h >= v).or(Some(v)),
                    )
                },
            );
            if let (Some(lo), Some(hi)) = (lo, hi) {
                bounds = bounds
                    .and(col(n.as_str()).gt_eq(lit(lo.clone())))
                    .and(col(n.as_str()).lt_eq(lit(hi.clone())));
            }
        }
    }
    let on: Vec<_> = names
        .iter()
        .map(|n| col(n.as_str()).eq(col(renamed(n))))
        .collect();

    // Exact candidates: files holding at least one matching row.
    let found = ctx
        .read_table(provider(table, None, true, scan_snapshot)?)?
        .filter(bounds)?
        .join_on(keys_df.clone(), JoinType::LeftSemi, on.clone())?
        .select(vec![col(DATA_FILE_PATH)])?
        .distinct()?
        .collect()
        .await?;
    let mut hit: HashSet<String> = HashSet::new();
    for batch in &found {
        let paths = datafusion::arrow::compute::cast(
            batch.column(0),
            &datafusion::arrow::datatypes::DataType::Utf8,
        )?;
        let paths = paths
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("utf8");
        hit.extend(paths.iter().flatten().map(strip_prefix));
    }
    if hit.is_empty() {
        return Ok(CopyOnWriteDelete::default());
    }

    let manifests = table.manifests(None, scan_snapshot).await?;
    let entries: Vec<(String, ManifestEntry)> = table
        .datafiles(&manifests, None, (None, None))
        .await?
        .try_collect()
        .await?;
    let mut files_to_overwrite: HashMap<String, Vec<String>> = HashMap::new();
    for (manifest, e) in &entries {
        if *e.status() != Status::Deleted
            && *e.data_file().content() == Content::Data
            && hit.contains(&strip_prefix(e.data_file().file_path()))
        {
            files_to_overwrite
                .entry(manifest.clone())
                .or_default()
                .push(e.data_file().file_path().clone());
        }
    }

    // Rewrite the hit files without the matching rows.
    let kept = ctx
        .read_table(provider(table, Some(hit), false, scan_snapshot)?)?
        .join_on(keys_df, JoinType::LeftAnti, on)?;
    let new_files = if is_empty(kept.clone()).await? {
        vec![]
    } else {
        let task_ctx = Arc::new(kept.task_ctx());
        let stream = kept.execute_stream().await?;
        write_parquet_data_files(table, stream, &task_ctx, None).await?
    };
    Ok(CopyOnWriteDelete {
        new_files,
        files_to_overwrite,
    })
}
