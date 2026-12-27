//! Branch round-trip against a live Lakekeeper (ignored by default). Needs LK_URL (ending in
//! `/catalog`), LK_TOKEN and LK_WAREHOUSE (the warehouse id), plus an existing `repl` namespace.
use std::{sync::Arc, time::Instant};

use datafusion::arrow::{
    array::{Int64Array, RecordBatch},
    datatypes::{DataType, Field, Schema as ArrowSchema},
    error::ArrowError,
};
use futures::{stream, TryStreamExt};
use iceberg_rest_catalog::{apis::configuration::Configuration, catalog::RestCatalog};
use iceberg_rust::{
    arrow::write::write_parquet_partitioned,
    catalog::{identifier::Identifier, tabular::Tabular, Catalog},
    spec::{
        arrow::schema::PARQUET_FIELD_ID_META_KEY,
        schema::Schema,
        snapshot::{SnapshotReference, SnapshotRetention},
        types::{PrimitiveType, StructField, Type},
    },
    table::Table,
};

fn batch(start: i64, n: i64) -> RecordBatch {
    let md =
        std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]);
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )
    .with_metadata(md)]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from_iter_values(start..start + n))],
    )
    .unwrap()
}

async fn append(table: &mut Table, branch: Option<&str>, start: i64) -> std::time::Duration {
    let files = write_parquet_partitioned(
        table,
        stream::iter([Ok::<_, ArrowError>(batch(start, 1000))]),
        branch,
    )
    .await
    .unwrap();
    let t = Instant::now();
    table
        .new_transaction(branch)
        .append_data(files)
        .commit()
        .await
        .unwrap();
    t.elapsed()
}

fn head(table: &Table, branch: Option<&str>) -> i64 {
    *table
        .metadata()
        .current_snapshot(branch)
        .unwrap()
        .unwrap()
        .snapshot_id()
}

async fn count_rows(table: &Table, branch: Option<&str>) -> i64 {
    let snapshot = head(table, branch);
    let manifests = table.manifests(None, Some(snapshot)).await.unwrap();
    let entries: Vec<_> = table
        .datafiles(&manifests, None, (None, Some(snapshot)))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    entries
        .iter()
        .map(|(_, e)| *e.data_file().record_count())
        .sum()
}

#[tokio::test]
#[ignore]
async fn branch_round_trip() {
    let (url, token, warehouse) = (
        std::env::var("LK_URL").unwrap(),
        std::env::var("LK_TOKEN").unwrap(),
        std::env::var("LK_WAREHOUSE").unwrap(),
    );
    let config = Configuration {
        base_path: url,
        bearer_access_token: Some(token),
        client: reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap(),
        ..Configuration::default()
    };
    let catalog: Arc<dyn Catalog> =
        Arc::new(RestCatalog::new(Some(&warehouse), config, None, false));
    let name = format!("branch_poc_{}", std::process::id());
    let schema = Schema::builder()
        .with_struct_field(StructField {
            id: 1,
            name: "id".into(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .build()
        .unwrap();
    let mut table = Table::builder()
        .with_name(&name)
        .with_schema(schema)
        .build(&["repl".to_owned()], catalog.clone())
        .await
        .unwrap();
    println!("created repl.{name}");

    let main_commit = append(&mut table, None, 0).await;
    append(&mut table, None, 1000).await;
    let base = head(&table, None);
    println!("main: 2 appends, head {base}, last commit {main_commit:?}");

    // Create the branch at main's head.
    let t = Instant::now();
    table
        .new_transaction(None)
        .set_snapshot_ref((
            "staging".into(),
            SnapshotReference {
                snapshot_id: base,
                retention: SnapshotRetention::default(),
            },
        ))
        .commit()
        .await
        .unwrap();
    println!("create branch: {:?}", t.elapsed());

    // Stage on the branch; main must stay untouched.
    let mut branch_commits = vec![];
    for i in 0..5 {
        branch_commits.push(append(&mut table, Some("staging"), 10_000 + i * 1000).await);
    }
    println!("5 branch appends, commit latencies: {branch_commits:?}");
    let Tabular::Table(reloaded) = catalog
        .clone()
        .load_tabular(&Identifier::new(&["repl".into()], &name))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(head(&reloaded, None), base, "main moved while staging");
    assert_eq!(count_rows(&reloaded, None).await, 2000);
    assert_eq!(count_rows(&reloaded, Some("staging")).await, 7000);
    let branch_head = head(&reloaded, Some("staging"));
    println!(
        "refs after staging: {:?}; metadata json: {} bytes, {} snapshots",
        reloaded.metadata().refs.keys().collect::<Vec<_>>(),
        serde_json::to_vec(reloaded.metadata()).unwrap().len(),
        reloaded.metadata().snapshots.len()
    );

    // Overwrite on the branch: swap one file for another.
    let mut table = reloaded;
    let snapshot = branch_head;
    let manifests = table.manifests(None, Some(snapshot)).await.unwrap();
    let entries: Vec<_> = table
        .datafiles(&manifests, None, (None, Some(snapshot)))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let (manifest, entry) = entries.first().unwrap().clone();
    let files = write_parquet_partitioned(
        &table,
        stream::iter([Ok::<_, ArrowError>(batch(50_000, 1000))]),
        Some("staging"),
    )
    .await
    .unwrap();
    let t = Instant::now();
    table
        .new_transaction(Some("staging"))
        .overwrite(
            files,
            std::collections::HashMap::from([(
                manifest,
                vec![entry.data_file().file_path().clone()],
            )]),
        )
        .commit()
        .await
        .unwrap();
    println!("overwrite on branch: {:?}", t.elapsed());
    let branch_head = head(&table, Some("staging"));
    assert_eq!(count_rows(&table, Some("staging")).await, 7000);
    if std::env::var("LK_PHASE").as_deref() == Ok("stage") {
        println!("stopped before fast-forward; table repl.{name}");
        return;
    }

    // Fast-forward main to the branch head, together with a property update in one commit.
    let t = Instant::now();
    table
        .new_transaction(None)
        .set_snapshot_ref((
            "main".into(),
            SnapshotReference {
                snapshot_id: branch_head,
                retention: SnapshotRetention::default(),
            },
        ))
        .update_properties(vec![("pgaa.test".into(), "1".into())])
        .commit()
        .await
        .unwrap();
    println!("fast-forward main + properties: {:?}", t.elapsed());
    let Tabular::Table(reloaded) = catalog
        .clone()
        .load_tabular(&Identifier::new(&["repl".into()], &name))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(head(&reloaded, None), branch_head);
    assert_eq!(count_rows(&reloaded, None).await, 7000);
    assert_eq!(
        reloaded
            .metadata()
            .properties
            .get("pgaa.test")
            .map(String::as_str),
        Some("1")
    );

    // Roll the branch back to the old snapshot.
    let mut table = reloaded;
    table
        .new_transaction(None)
        .set_snapshot_ref((
            "staging".into(),
            SnapshotReference {
                snapshot_id: base,
                retention: SnapshotRetention::default(),
            },
        ))
        .commit()
        .await
        .unwrap();
    assert_eq!(head(&table, Some("staging")), base);
    println!("rollback of the branch ok");

    catalog
        .drop_table(&Identifier::new(&["repl".into()], &name))
        .await
        .unwrap();
    println!("dropped");
}

/// Fast-forwards main of `LK_TABLE` to its `staging` branch and drops the branch's table afterwards
/// only if `LK_DROP` is set.
#[tokio::test]
#[ignore]
async fn promote() {
    let config = Configuration {
        base_path: std::env::var("LK_URL").unwrap(),
        bearer_access_token: Some(std::env::var("LK_TOKEN").unwrap()),
        client: reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap(),
        ..Configuration::default()
    };
    let warehouse = std::env::var("LK_WAREHOUSE").unwrap();
    let catalog: Arc<dyn Catalog> =
        Arc::new(RestCatalog::new(Some(&warehouse), config, None, false));
    let name = std::env::var("LK_TABLE").unwrap();
    let id = Identifier::new(&["repl".into()], &name);
    let Tabular::Table(mut table) = catalog.clone().load_tabular(&id).await.unwrap() else {
        panic!()
    };
    let branch_head = head(&table, Some("staging"));
    table
        .new_transaction(None)
        .set_snapshot_ref((
            "main".into(),
            SnapshotReference {
                snapshot_id: branch_head,
                retention: SnapshotRetention::default(),
            },
        ))
        .commit()
        .await
        .unwrap();
    println!("promoted main of repl.{name} to {branch_head}");
    if std::env::var("LK_DROP").is_ok() {
        catalog.drop_table(&id).await.unwrap();
        println!("dropped");
    }
}
