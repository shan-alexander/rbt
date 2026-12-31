use super::*;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use std::time::{Duration, UNIX_EPOCH};

fn write_arrow(root: &Path, name: &str, value: i64, mtime: u64) -> Result<()> {
    let path = root.join("lake/bronze/day=2026-01-01").join(name);
    std::fs::create_dir_all(path.parent().unwrap())?;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![value]))],
    )?;
    let file = std::fs::File::create(path)?;
    let mut writer = FileWriter::try_new(file, &schema)?;
    writer.write(&batch)?;
    writer.finish()?;
    writer
        .get_mut()
        .set_modified(UNIX_EPOCH + Duration::from_secs(mtime))?;
    Ok(())
}

fn fixture() -> Result<tempfile::TempDir> {
    let temp = tempfile::tempdir()?;
    write_arrow(temp.path(), "a.arrow", 1, 1_700_000_100)?;
    write_arrow(temp.path(), "b.arrow", 2, 1_700_000_000)?;
    Ok(temp)
}

fn request(extra: &str) -> Result<crate::core::frontmatter::StagingFrontmatter> {
    let yaml = format!(
        "source_format: arrow_ipc
scan_path: lake/bronze
force_scan: true
{extra}"
    );
    Ok(serde_yaml::from_str(&yaml)?)
}

async fn read_spill(root: &Path, extra: &str) -> Result<(Vec<String>, Vec<Vec<String>>)> {
    let fm = request(extra)?;
    let ctx = SessionContext::new();
    let cfg = crate::core::project::RbtProjectConfig::default();
    assert!(cfg.scan.reuse_register);
    let provider = scan_spill_to_listing(
        &ctx,
        root,
        &fm,
        SourceFormat::ArrowIpc,
        &cfg,
        "bronze",
        "events",
        None,
    )
    .await?;
    ctx.register_table("events", provider)?;
    let batches = ctx
        .sql("SELECT * FROM events ORDER BY v")
        .await?
        .collect()
        .await?;
    let schema = batches
        .first()
        .map(|b| b.schema())
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    let names = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::new();
            for col in batch.columns() {
                values.push(arrow::util::display::array_value_to_string(
                    col.as_ref(),
                    row,
                )?);
            }
            rows.push(values);
        }
    }
    Ok((names, rows))
}

fn spill_path(root: &Path) -> PathBuf {
    root.join(".rbt/bronze_spill/bronze__events.parquet")
}

#[tokio::test]
async fn changed_column_options_rebuild_bronze_spill() -> Result<()> {
    let temp = fixture()?;
    let root = temp.path();

    let (names, _) = read_spill(root, "").await?;
    assert_eq!(names, ["v"]);

    let (names, rows) = read_spill(
        root,
        "partition_by: [day]
",
    )
    .await?;
    assert_eq!(names, ["v", "day"]);
    assert!(rows.iter().all(|r| r[1] == "2026-01-01"));

    let (names, rows) = read_spill(
        root,
        "partition_by: [day]
inject_source_path: true
",
    )
    .await?;
    assert_eq!(names, ["v", "day", "_source_path"]);
    assert!(rows[0][2].ends_with("a.arrow"));

    let (names, _) = read_spill(
        root,
        "inject_ingest_seq: true
inject_source_mtime: true
",
    )
    .await?;
    assert_eq!(names, ["v", "_ingest_seq", "_source_mtime"]);

    let (names, rows) = read_spill(root, "").await?;
    assert_eq!(names, ["v"]);
    assert_eq!(rows, [["1"], ["2"]]);
    Ok(())
}

#[tokio::test]
async fn changed_scan_order_rebuilds_ingest_sequence() -> Result<()> {
    let temp = fixture()?;
    let root = temp.path();

    let (_, rows) = read_spill(
        root,
        "inject_ingest_seq: true
scan_order: path
",
    )
    .await?;
    assert_eq!(rows, [["1", "0"], ["2", "1"]]);

    let (_, rows) = read_spill(
        root,
        "inject_ingest_seq: true
scan_order: mtime
",
    )
    .await?;
    assert_eq!(rows, [["1", "1"], ["2", "0"]]);
    Ok(())
}

#[tokio::test]
async fn unchanged_scan_options_reuse_bronze_spill() -> Result<()> {
    let temp = fixture()?;
    let root = temp.path();
    let extra = "inject_source_path: true
";
    let (names, _) = read_spill(root, extra).await?;
    assert_eq!(names, ["v", "_source_path"]);

    // Replace the cached parquet with recognizable content. An unchanged request must
    // read this cache rather than decode the source files again.
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("_source_path", DataType::Utf8, false),
    ]));
    let marker = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![99])),
            Arc::new(StringArray::from(vec!["cached"])),
        ],
    )?;
    let file = std::fs::File::create(spill_path(root))?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None)?;
    writer.write(&marker)?;
    writer.close()?;

    let (_, rows) = read_spill(root, extra).await?;
    assert_eq!(rows, [["99", "cached"]]);

    // Old sidecars did not include scan options, so they must be rebuilt once.
    let sidecar = spill_register_sidecar_path(&spill_path(root));
    let mut old: serde_json::Value = serde_json::from_slice(&std::fs::read(&sidecar)?)?;
    old.as_object_mut().unwrap().remove("scan_options");
    std::fs::write(&sidecar, serde_json::to_vec(&old)?)?;
    let (_, rows) = read_spill(root, extra).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "1");
    Ok(())
}
