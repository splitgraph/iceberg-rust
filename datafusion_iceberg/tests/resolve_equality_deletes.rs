use datafusion::{
    arrow::{error::ArrowError, record_batch::RecordBatch},
    assert_batches_eq,
    prelude::SessionContext,
};
use datafusion_iceberg::catalog::catalog::IcebergCatalog;
use datafusion_iceberg::cow_delete::plan_copy_on_write_delete;
use datafusion_iceberg::resolve_deletes::resolve_equality_deletes;
use futures::stream;
use iceberg_rust::catalog::identifier::Identifier;
use iceberg_rust::catalog::tabular::Tabular;
use iceberg_rust::spec::namespace::Namespace;
use iceberg_rust::{
    arrow::write::write_equality_deletes_parquet_partitioned,
    catalog::Catalog,
    object_store::ObjectStoreBuilder,
    spec::{
        partition::{PartitionField, PartitionSpec, Transform},
        schema::Schema,
        types::{PrimitiveType, StructField, Type},
    },
    table::Table,
};
use iceberg_sql_catalog::SqlCatalog;
use object_store::local::LocalFileSystem;
use std::sync::Arc;
use tempfile::TempDir;

async fn run_query(query: &str, ctx: &SessionContext) -> Vec<RecordBatch> {
    ctx.sql(query)
        .await
        .expect("Failed to create plan for query")
        .collect()
        .await
        .expect("Failed to execute query")
}

#[tokio::test]
pub async fn test_resolve_equality_deletes() {
    let temp_dir = TempDir::new().unwrap();
    let table_dir = format!("{}/test/orders", temp_dir.path().to_str().unwrap());
    let object_store = ObjectStoreBuilder::Filesystem(Arc::new(LocalFileSystem::new()));

    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", object_store.clone())
            .await
            .unwrap(),
    );

    catalog
        .create_namespace(&Namespace::try_new(&["test".to_string()]).unwrap(), None)
        .await
        .unwrap();

    let schema = Schema::builder()
        .with_struct_field(StructField {
            id: 1,
            name: "id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 2,
            name: "customer_id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 3,
            name: "product_id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 4,
            name: "date".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Date),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 5,
            name: "amount".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Int),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .build()
        .unwrap();

    let partition_spec = PartitionSpec::builder()
        .with_partition_field(PartitionField::new(4, 1000, "date_day", Transform::Day))
        .build()
        .expect("Failed to create partition spec");

    let table = Table::builder()
        .with_name("orders")
        .with_location(&table_dir)
        .with_schema(schema)
        .with_partition_spec(partition_spec)
        .build(&["test".to_owned()], catalog.clone())
        .await
        .expect("Failed to create table");

    let ctx = SessionContext::new();

    let datafusion_catalog = Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap());

    ctx.register_catalog("warehouse", datafusion_catalog);

    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3);",
        &ctx,
    )
    .await;
    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2);",
        &ctx,
    )
    .await;

    let to_delete = run_query("SELECT id, customer_id, product_id, date FROM warehouse.test.orders WHERE id IN (1, 3) order by id", &ctx).await;
    let files = write_equality_deletes_parquet_partitioned(
        &table,
        stream::iter(to_delete.into_iter().map(Ok::<_, ArrowError>)),
        None,
        &[1, 2, 3, 4],
    )
    .await
    .unwrap();

    let load = || async {
        let Tabular::Table(t) = catalog
            .clone()
            .load_tabular(&Identifier::new(&["test".to_string()], "orders"))
            .await
            .unwrap()
        else {
            panic!("Tabular should be a table");
        };
        t
    };
    let mut table = load().await;
    table
        .new_transaction(None)
        .append_delete(files)
        .commit()
        .await
        .unwrap();

    // Re-add a deleted key afterwards: it must survive resolution.
    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 9);",
        &ctx,
    )
    .await;

    let expected = [
        "+----+-------------+------------+------------+--------+",
        "| id | customer_id | product_id | date       | amount |",
        "+----+-------------+------------+------------+--------+",
        "| 1  | 1           | 1          | 2020-01-01 | 9      |",
        "| 2  | 2           | 1          | 2020-01-01 | 1      |",
        "| 4  | 1           | 2          | 2020-02-02 | 1      |",
        "| 5  | 1           | 1          | 2020-02-02 | 2      |",
        "+----+-------------+------------+------------+--------+",
    ];
    let batches = run_query("select * from warehouse.test.orders order by id", &ctx).await;
    assert_batches_eq!(expected, &batches);

    let mut table = load().await;
    let before: std::collections::HashSet<String> = live_data_files(&table).await;
    let summary = resolve_equality_deletes(&mut table).await.unwrap();
    assert_eq!(
        summary.rewritten_data_files, 1,
        "only the 2020-01-01 file is affected"
    );
    assert_eq!(summary.removed_delete_files, 1);

    let table = load().await;
    let after = live_data_files(&table).await;
    let (equality, data) = count_by_content(&table).await;
    assert_eq!(equality, 0, "delete files must be gone");
    assert_eq!(data, after.len());
    // 3 files before (A, B, A2); A replaced by one new file, B and A2 untouched.
    assert_eq!(before.intersection(&after).count(), 2);
    assert_eq!(after.len(), 3);

    let batches = run_query("select * from warehouse.test.orders order by id", &ctx).await;
    assert_batches_eq!(expected, &batches);

    // Resolving again is a no-op.
    let mut table = load().await;
    assert!(
        !resolve_equality_deletes(&mut table)
            .await
            .unwrap()
            .committed
    );
}

#[tokio::test]
pub async fn test_copy_on_write_delete() {
    let temp_dir = TempDir::new().unwrap();
    let table_dir = format!("{}/test/orders", temp_dir.path().to_str().unwrap());
    let object_store = ObjectStoreBuilder::Filesystem(Arc::new(LocalFileSystem::new()));

    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", object_store.clone())
            .await
            .unwrap(),
    );

    catalog
        .create_namespace(&Namespace::try_new(&["test".to_string()]).unwrap(), None)
        .await
        .unwrap();

    let schema = Schema::builder()
        .with_struct_field(StructField {
            id: 1,
            name: "id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 2,
            name: "customer_id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 3,
            name: "product_id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 4,
            name: "date".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Date),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 5,
            name: "amount".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Int),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .build()
        .unwrap();

    let partition_spec = PartitionSpec::builder()
        .with_partition_field(PartitionField::new(4, 1000, "date_day", Transform::Day))
        .build()
        .expect("Failed to create partition spec");

    let _table = Table::builder()
        .with_name("orders")
        .with_location(&table_dir)
        .with_schema(schema)
        .with_partition_spec(partition_spec)
        .build(&["test".to_owned()], catalog.clone())
        .await
        .expect("Failed to create table");

    let ctx = SessionContext::new();

    let datafusion_catalog = Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap());

    ctx.register_catalog("warehouse", datafusion_catalog);

    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3);",
        &ctx,
    )
    .await;
    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2);",
        &ctx,
    )
    .await;

    let load = || async {
        let Tabular::Table(t) = catalog
            .clone()
            .load_tabular(&Identifier::new(&["test".to_string()], "orders"))
            .await
            .unwrap()
        else {
            panic!("Tabular should be a table");
        };
        t
    };
    let table = load().await;
    let before = live_data_files(&table).await;
    let keys = run_query(
        "SELECT id FROM warehouse.test.orders WHERE id IN (1, 3, 5) order by id",
        &ctx,
    )
    .await;
    let plan = plan_copy_on_write_delete(&table, &[1], keys, None)
        .await
        .unwrap();
    assert_eq!(
        plan.files_to_overwrite
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        2,
        "both files hold keys"
    );
    let mut table = table;
    table
        .new_transaction(None)
        .overwrite(plan.new_files, plan.files_to_overwrite)
        .commit()
        .await
        .unwrap();
    // A key that matches nothing plans no work.
    let none = run_query("SELECT cast(99 as bigint) as id", &ctx).await;
    let table = load().await;
    let plan = plan_copy_on_write_delete(&table, &[1], none, None)
        .await
        .unwrap();
    assert!(plan.new_files.is_empty() && plan.files_to_overwrite.is_empty());

    let expected = [
        "+----+-------------+------------+------------+--------+",
        "| id | customer_id | product_id | date       | amount |",
        "+----+-------------+------------+------------+--------+",
        "| 2  | 2           | 1          | 2020-01-01 | 1      |",
        "| 4  | 1           | 2          | 2020-02-02 | 1      |",
        "+----+-------------+------------+------------+--------+",
    ];
    let batches = run_query("select * from warehouse.test.orders order by id", &ctx).await;
    assert_batches_eq!(expected, &batches);
    let (equality, _) = count_by_content(&table).await;
    assert_eq!(equality, 0, "no delete files were ever written");
    assert!(before
        .intersection(&live_data_files(&table).await)
        .next()
        .is_none());
}

#[tokio::test]
pub async fn test_branch_staging_and_promotion() {
    let temp_dir = TempDir::new().unwrap();
    let table_dir = format!("{}/test/orders", temp_dir.path().to_str().unwrap());
    let object_store = ObjectStoreBuilder::Filesystem(Arc::new(LocalFileSystem::new()));

    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", object_store.clone())
            .await
            .unwrap(),
    );

    catalog
        .create_namespace(&Namespace::try_new(&["test".to_string()]).unwrap(), None)
        .await
        .unwrap();

    let schema = Schema::builder()
        .with_struct_field(StructField {
            id: 1,
            name: "id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 2,
            name: "customer_id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 3,
            name: "product_id".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 4,
            name: "date".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Date),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 5,
            name: "amount".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Int),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .build()
        .unwrap();

    let partition_spec = PartitionSpec::builder()
        .with_partition_field(PartitionField::new(4, 1000, "date_day", Transform::Day))
        .build()
        .expect("Failed to create partition spec");

    let _table = Table::builder()
        .with_name("orders")
        .with_location(&table_dir)
        .with_schema(schema)
        .with_partition_spec(partition_spec)
        .build(&["test".to_owned()], catalog.clone())
        .await
        .expect("Failed to create table");

    let ctx = SessionContext::new();

    let datafusion_catalog = Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap());

    ctx.register_catalog("warehouse", datafusion_catalog);

    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3);",
        &ctx,
    )
    .await;
    run_query(
        "INSERT INTO warehouse.test.orders (id, customer_id, product_id, date, amount) VALUES
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2);",
        &ctx,
    )
    .await;

    let load = || async {
        let Tabular::Table(t) = catalog
            .clone()
            .load_tabular(&Identifier::new(&["test".to_string()], "orders"))
            .await
            .unwrap()
        else {
            panic!("Tabular should be a table");
        };
        t
    };
    use datafusion_iceberg::table::{DataFusionTable, DataFusionTableConfigBuilder};
    use iceberg_rust::spec::snapshot::{SnapshotReference, SnapshotRetention};

    let head_of = |t: &Table, branch: Option<&str>| {
        *t.metadata()
            .current_snapshot(branch)
            .unwrap()
            .unwrap()
            .snapshot_id()
    };
    // Rows of main (None) or of a branch head, read through the table provider.
    let rows = |branch: Option<&'static str>| {
        let ctx = ctx.clone();
        let load = &load;
        async move {
            let table = load().await;
            let snapshot = head_of(&table, branch);
            let config = DataFusionTableConfigBuilder::default()
                .enable_data_file_path_column(false)
                .enable_manifest_file_path_column(false)
                .scan_snapshot(Some(snapshot))
                .build()
                .unwrap();
            let provider = DataFusionTable::new_with_config(
                Tabular::Table(table),
                None,
                None,
                None,
                Some(config),
            );
            ctx.register_table("staged_view", Arc::new(provider))
                .unwrap();
            let b = run_query("select id from staged_view order by id", &ctx).await;
            ctx.deregister_table("staged_view").unwrap();
            b.iter()
                .flat_map(|b| {
                    let a = b
                        .column(0)
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                        .unwrap();
                    (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
                })
                .collect::<Vec<i64>>()
        }
    };

    let mut table = load().await;
    let base = head_of(&table, None);
    assert_eq!(rows(None).await, vec![1, 2, 3, 4, 5]);

    // First staging flush: delete id 1; the branch doesn't exist yet, so it is forked from main.
    let keys = run_query("SELECT cast(1 as bigint) as id", &ctx).await;
    let plan = plan_copy_on_write_delete(&table, &[1], keys, Some("staging"))
        .await
        .unwrap();
    table
        .new_transaction(Some("staging"))
        .overwrite(plan.new_files, plan.files_to_overwrite)
        .commit()
        .await
        .unwrap();
    assert_eq!(
        head_of(&load().await, None),
        base,
        "main must not move while staging"
    );
    assert_eq!(rows(None).await, vec![1, 2, 3, 4, 5]);
    assert_eq!(rows(Some("staging")).await, vec![2, 3, 4, 5]);

    // Second flush plans against the branch head (the first flush's result), not main.
    let mut table = load().await;
    let keys = run_query("SELECT cast(3 as bigint) as id", &ctx).await;
    let plan = plan_copy_on_write_delete(&table, &[1], keys, Some("staging"))
        .await
        .unwrap();
    table
        .new_transaction(Some("staging"))
        .overwrite(plan.new_files, plan.files_to_overwrite)
        .commit()
        .await
        .unwrap();
    assert_eq!(rows(None).await, vec![1, 2, 3, 4, 5]);
    assert_eq!(rows(Some("staging")).await, vec![2, 4, 5]);

    // Promote: main takes the branch head, the branch goes away, properties land, all in one commit.
    let mut table = load().await;
    let branch_head = head_of(&table, Some("staging"));
    table
        .new_transaction(None)
        .set_snapshot_ref((
            "main".into(),
            SnapshotReference {
                snapshot_id: branch_head,
                retention: SnapshotRetention::default(),
            },
        ))
        .remove_snapshot_ref("staging".into())
        .update_properties(vec![("pgaa.test".into(), "1".into())])
        .commit()
        .await
        .unwrap();
    let table = load().await;
    assert_eq!(head_of(&table, None), branch_head);
    assert!(!table.metadata().refs.contains_key("staging"));
    assert_eq!(
        table
            .metadata()
            .properties
            .get("pgaa.test")
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(rows(None).await, vec![2, 4, 5]);
    // Removing a branch that is already gone is a no-op.
    let mut table = table;
    table
        .new_transaction(None)
        .remove_snapshot_ref("staging".into())
        .commit()
        .await
        .unwrap();
}

async fn live_data_files(table: &Table) -> std::collections::HashSet<String> {
    use futures::TryStreamExt;
    use iceberg_rust::spec::manifest::{Content, Status};
    let manifests = table.manifests(None, None).await.unwrap();
    let entries: Vec<_> = table
        .datafiles(&manifests, None, (None, None))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    entries
        .into_iter()
        .filter(|(_, e)| {
            *e.status() != Status::Deleted && *e.data_file().content() == Content::Data
        })
        .map(|(_, e)| e.data_file().file_path().clone())
        .collect()
}

async fn count_by_content(table: &Table) -> (usize, usize) {
    use futures::TryStreamExt;
    use iceberg_rust::spec::manifest::{Content, Status};
    let manifests = table.manifests(None, None).await.unwrap();
    let entries: Vec<_> = table
        .datafiles(&manifests, None, (None, None))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let live = entries
        .iter()
        .filter(|(_, e)| *e.status() != Status::Deleted);
    let eq = live
        .clone()
        .filter(|(_, e)| *e.data_file().content() == Content::EqualityDeletes)
        .count();
    let data = live
        .filter(|(_, e)| *e.data_file().content() == Content::Data)
        .count();
    (eq, data)
}
