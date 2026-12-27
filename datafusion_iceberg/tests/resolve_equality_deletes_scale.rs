//! Scale check for `resolve_equality_deletes`; run with
//! `cargo test --release -p datafusion_iceberg --test resolve_equality_deletes_scale -- --ignored --nocapture`.
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::error::ArrowError;
use datafusion::prelude::SessionContext;
use datafusion_iceberg::{
    catalog::catalog::IcebergCatalog, cow_delete::plan_copy_on_write_delete,
    resolve_deletes::resolve_equality_deletes,
};
use futures::stream;
use iceberg_rust::{
    arrow::write::{write_equality_deletes_parquet_partitioned, write_parquet_partitioned},
    catalog::{identifier::Identifier, namespace::Namespace, tabular::Tabular, Catalog},
    object_store::ObjectStoreBuilder,
    spec::{
        arrow::schema::PARQUET_FIELD_ID_META_KEY,
        schema::Schema,
        types::{PrimitiveType, StructField, Type},
    },
    table::Table,
};
use iceberg_sql_catalog::SqlCatalog;
use object_store::local::LocalFileSystem;
use tempfile::TempDir;

const FILES: i64 = 100;
const ROWS: i64 = 50_000;

fn arrow_schema() -> Arc<ArrowSchema> {
    let md = |id: &str| {
        std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
    };
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(md("1")),
        Field::new("payload", DataType::Utf8, false).with_metadata(md("2")),
    ]))
}

async fn scalar(ctx: &SessionContext, q: &str) -> i64 {
    let b = ctx.sql(q).await.unwrap().collect().await.unwrap();
    b[0].column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

async fn run(name: &str, delete_ids: Vec<i64>, cow: bool) {
    let dir = TempDir::new().unwrap();
    let location = format!("{}/test/t", dir.path().to_str().unwrap());
    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new(
            "sqlite://",
            "wh",
            ObjectStoreBuilder::Filesystem(Arc::new(LocalFileSystem::new())),
        )
        .await
        .unwrap(),
    );
    catalog
        .create_namespace(&Namespace::try_new(&["test".to_string()]).unwrap(), None)
        .await
        .unwrap();
    let field = |id, name: &str, t| StructField {
        id,
        name: name.to_string(),
        required: true,
        field_type: Type::Primitive(t),
        doc: None,
        initial_default: None,
        write_default: None,
    };
    let schema = Schema::builder()
        .with_struct_field(field(1, "id", PrimitiveType::Long))
        .with_struct_field(field(2, "payload", PrimitiveType::String))
        .build()
        .unwrap();
    let mut table = Table::builder()
        .with_name("t")
        .with_location(&location)
        .with_schema(schema)
        .build(&["test".to_owned()], catalog.clone())
        .await
        .unwrap();

    for f in 0..FILES {
        let ids: Vec<i64> = (f * ROWS..(f + 1) * ROWS).collect();
        let payload: Vec<String> = ids.iter().map(|i| format!("row-{i:0>40}")).collect();
        let batch = RecordBatch::try_new(
            arrow_schema(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(payload)),
            ],
        )
        .unwrap();
        let files =
            write_parquet_partitioned(&table, stream::iter([Ok::<_, ArrowError>(batch)]), None)
                .await
                .unwrap();
        table
            .new_transaction(None)
            .append_data(files)
            .commit()
            .await
            .unwrap();
    }

    let n_deletes = delete_ids.len() as i64;
    let delete_ids_sql = delete_ids
        .iter()
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let del_schema = Arc::new(ArrowSchema::new(vec![arrow_schema().field(0).clone()]));
    let del =
        RecordBatch::try_new(del_schema, vec![Arc::new(Int64Array::from(delete_ids))]).unwrap();
    if cow {
        // Files the scan plans to open: IN-list pruning vs a min/max range over the same keys.
        let ctx = SessionContext::new();
        ctx.register_catalog(
            "wh",
            Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap()),
        );
        let ids = del.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let list = ids
            .iter()
            .flatten()
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let (lo, hi) = (
            ids.iter().flatten().min().unwrap(),
            ids.iter().flatten().max().unwrap(),
        );
        for (label, pred) in [
            ("IN list", format!("id in ({list})")),
            ("min/max range", format!("id >= {lo} and id <= {hi}")),
        ] {
            let plan = ctx
                .sql(&format!("select id from wh.test.t where {pred}"))
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            println!(
                "{name}: {label} plans {} of {FILES} files",
                text.split(['[', ']', ',', ' '])
                    .filter(|t| t.contains(".parquet:"))
                    .map(|t| t.split(':').next().unwrap().to_owned())
                    .collect::<std::collections::HashSet<_>>()
                    .len()
            );
        }
    }
    if cow {
        let t = Instant::now();
        let plan = plan_copy_on_write_delete(&table, &[1], vec![del.clone()], None)
            .await
            .unwrap();
        let planned = t.elapsed();
        let n_removed = plan
            .files_to_overwrite
            .values()
            .map(Vec::len)
            .sum::<usize>();
        let t = Instant::now();
        table
            .new_transaction(None)
            .overwrite(plan.new_files, plan.files_to_overwrite)
            .commit()
            .await
            .unwrap();
        println!(
            "{name} (copy-on-write): {n_deletes} keys over {FILES} files -> rewrote {n_removed} files; plan {planned:?}, commit {:?}",
            t.elapsed()
        );
        return;
    }
    let del_files = write_equality_deletes_parquet_partitioned(
        &table,
        stream::iter([Ok::<_, ArrowError>(del)]),
        None,
        &[1],
    )
    .await
    .unwrap();
    table
        .new_transaction(None)
        .append_delete(del_files)
        .commit()
        .await
        .unwrap();

    let load = || async {
        let Tabular::Table(t) = catalog
            .clone()
            .load_tabular(&Identifier::new(&["test".to_string()], "t"))
            .await
            .unwrap()
        else {
            panic!()
        };
        t
    };
    let ctx = SessionContext::new();
    ctx.register_catalog(
        "wh",
        Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap()),
    );

    // Row-level checks that must decode both columns (not answerable from file statistics).
    let valid = "select count(*) from wh.test.t where payload = concat('row-', lpad(cast(id as varchar), 40, '0'))";
    let deleted_list = delete_ids_sql.clone();
    let gone = format!("select count(*) from wh.test.t where id in ({deleted_list})");
    let neighbours = format!(
        "select count(*) from wh.test.t where id + 1 in ({deleted_list}) and payload like 'row-%'"
    );
    let neighbours_before = scalar(&ctx, &neighbours).await;
    assert_eq!(scalar(&ctx, &gone).await, 0);
    let t = Instant::now();
    let before = scalar(&ctx, "select count(*) from wh.test.t").await;
    let scan_with_deletes = t.elapsed();
    assert_eq!(before, FILES * ROWS - n_deletes);

    let mut table: Table = load().await;
    let t = Instant::now();
    let summary = resolve_equality_deletes(&mut table).await.unwrap();
    let resolve = t.elapsed();

    let t = Instant::now();
    let after = scalar(&ctx, "select count(*) from wh.test.t").await;
    let scan_after = t.elapsed();
    assert_eq!(after, before);
    assert_eq!(
        scalar(&ctx, valid).await,
        before,
        "payload no longer matches id"
    );
    assert_eq!(scalar(&ctx, &gone).await, 0, "deleted ids resurrected");
    assert_eq!(
        scalar(&ctx, &neighbours).await,
        neighbours_before,
        "neighbouring rows changed"
    );
    println!(
        "{name}: {n_deletes} deletes over {} rows / {FILES} files -> rewrote {} files, removed {} delete files; \
         count(*) before {scan_with_deletes:?}, resolve {resolve:?}, count(*) after {scan_after:?}",
        FILES * ROWS,
        summary.rewritten_data_files,
        summary.removed_delete_files
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn scale() {
    // 5 keys in 5 far-apart files: a min/max range covers every file, per-file bounds do not.
    let few = vec![
        3 * ROWS + 7,
        30 * ROWS + 7,
        55 * ROWS + 7,
        70 * ROWS + 7,
        95 * ROWS + 7,
    ];
    run("scattered-few", few, true).await;
    // 1000 keys inside the first 3 files.
    run("clustered", (0..1000).map(|i| i * 150).collect(), false).await;
    // 1000 keys spread over every file: the worst case, equal to a full rewrite.
    run(
        "spread",
        (0..1000).map(|i| i * (FILES * ROWS / 1000)).collect(),
        false,
    )
    .await;
}
