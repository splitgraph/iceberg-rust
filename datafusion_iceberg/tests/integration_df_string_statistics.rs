//! Min/max bounds of string columns must have the type of the scan schema, or aggregates answered
//! from statistics fail the plan's schema check.

#[path = "df_common/mod.rs"]
mod df_common;

use df_common::{boot_df_stack, execute_sql};

#[tokio::test]
async fn string_column_min_max_from_statistics() {
    let ctx = boot_df_stack().await;
    execute_sql(&ctx, "CREATE SCHEMA warehouse.stats_str").await;
    execute_sql(
        &ctx,
        "CREATE EXTERNAL TABLE warehouse.stats_str.t (id BIGINT NOT NULL, label STRING) \
         STORED AS ICEBERG LOCATION '/warehouse/stats_str/t'",
    )
    .await;
    execute_sql(
        &ctx,
        "INSERT INTO warehouse.stats_str.t VALUES (1, 'b'), (2, 'a'), (3, 'c')",
    )
    .await;
    let batches = ctx
        .sql("SELECT max(label) label FROM warehouse.stats_str.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rendered = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    assert!(rendered.contains("| c "), "{rendered}");
}
