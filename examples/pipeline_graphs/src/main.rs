//! Named DAG-of-DAGs showcase (ADR-012).
//!
//! ```text
//! dim_daily ──┬─► fact_hourly
//!             └─► fact_daily
//! ```
//!
//! Default `max_inflight = 2`: independent facts run on private sessions after dim.
//! Skip algebra: dirty hourly does **not** rebuild daily; dirty dim forces both facts.

use anyhow::{Context, Result};
use rbt::prelude::*;
use rbt::{SourceFormat, StagingFrontmatter};
use std::fs;
use std::path::{Path, PathBuf};

fn bronze_dag(model: &str, scan_file: &str, table: &str, out: &Path) -> Result<ModelDag> {
    let fm = StagingFrontmatter {
        scan_path: Some(scan_file.into()),
        source_format: Some(SourceFormat::Jsonl),
        source_name: Some("bronze".into()),
        source_table: Some(table.into()),
        ..Default::default()
    };
    DagBuilder::new()
        .model(
            ModelSpec::sql(
                model,
                format!("SELECT * FROM {{{{ source('bronze', '{table}') }}}}"),
            )
            .layer(ModelLayer::Staging)
            .materialization(Materialization::Table)
            .frontmatter(fm)
            .output_path(out.to_string_lossy()),
        )
        .build()
        .with_context(|| format!("build DAG '{model}'"))
}

fn skip_scope() -> RunScope {
    let mut s = RunScope::new();
    s.skip_if_fingerprint_match = true;
    s.write_receipt = true;
    s
}

fn print_summary(label: &str, summary: &PipelineExecutionSummary) {
    println!("\n=== {label} (inflight={}) ===", summary.max_inflight);
    for g in &summary.graphs {
        let status = if g.skipped { "SKIP" } else { "RUN " };
        let forced = if g.forced_by_upstream {
            " [forced by upstream]"
        } else {
            ""
        };
        println!(
            "  {status} {:<12} models={}{}",
            g.name, g.dag.models_executed, forced
        );
        if let Some(ref r) = g.skip_reason {
            println!("           {r}");
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let bronze = root.join("lake/bronze");
    let out = root.join("lake/out");
    fs::create_dir_all(&out)?;

    // Working copies so we can dirty hourly without editing the committed fixtures.
    let work = root.join("lake/out/work");
    fs::create_dir_all(&work)?;
    for name in ["dim.jsonl", "hourly.jsonl", "daily.jsonl"] {
        fs::copy(bronze.join(name), work.join(name))?;
    }

    let dim_out = out.join("stg_dim.parquet");
    let hourly_out = out.join("stg_hourly.parquet");
    let daily_out = out.join("stg_daily.parquet");

    let pipeline = Pipeline::builder("medallion")
        .graph(
            PipelineGraph::new(
                "dim_daily",
                bronze_dag("stg_dim", "dim.jsonl", "dim", &dim_out)?,
            )
            .with_scope(skip_scope())
            .with_output_dir(&out),
        )
        .graph(
            PipelineGraph::new(
                "fact_hourly",
                bronze_dag("stg_hourly", "hourly.jsonl", "hourly", &hourly_out)?,
            )
            .with_scope(skip_scope())
            .with_output_dir(&out),
        )
        .graph(
            PipelineGraph::new(
                "fact_daily",
                bronze_dag("stg_daily", "daily.jsonl", "daily", &daily_out)?,
            )
            .with_scope(skip_scope())
            .with_output_dir(&out),
        )
        .edge("dim_daily", "fact_hourly")
        .edge("dim_daily", "fact_daily")
        .max_inflight(2)
        .build()?;

    let engine = TransformationEngine::new();
    let cfg = RbtProjectConfig::default();

    let s1 = engine
        .execute_pipeline(&pipeline, &work, &out, &cfg)
        .await?;
    print_summary("run 1 — first materialize", &s1);

    let s2 = engine
        .execute_pipeline(&pipeline, &work, &out, &cfg)
        .await?;
    print_summary("run 2 — all graphs clean", &s2);

    fs::write(
        work.join("hourly.jsonl"),
        "{\"id\":101,\"grain\":\"hourly\"}\n{\"id\":102,\"grain\":\"hourly\"}\n{\"id\":103,\"grain\":\"hourly\"}\n",
    )?;
    let plan = plan_pipeline_skip(&pipeline, &work, &cfg)?;
    println!(
        "\nplan after dirty hourly: run_graphs={:?}",
        plan.run_graphs
    );
    let s3 = engine
        .execute_pipeline(&pipeline, &work, &out, &cfg)
        .await?;
    print_summary("run 3 — dirty hourly (daily must skip)", &s3);

    fs::write(
        work.join("dim.jsonl"),
        "{\"id\":1,\"name\":\"alpha\"}\n{\"id\":2,\"name\":\"beta\"}\n{\"id\":3,\"name\":\"gamma\"}\n",
    )?;
    let plan = plan_pipeline_skip(&pipeline, &work, &cfg)?;
    println!("\nplan after dirty dim: run_graphs={:?}", plan.run_graphs);
    let s4 = engine
        .execute_pipeline(&pipeline, &work, &out, &cfg)
        .await?;
    print_summary("run 4 — dirty dim forces both facts", &s4);

    let hourly = s3.graph("fact_hourly").expect("hourly");
    let daily = s3.graph("fact_daily").expect("daily");
    anyhow::ensure!(!hourly.skipped, "dirty hourly should run");
    anyhow::ensure!(
        daily.skipped,
        "independent daily must skip when only hourly is dirty"
    );
    anyhow::ensure!(
        !s4.graph("fact_hourly").unwrap().skipped
            && !s4.graph("fact_daily").unwrap().skipped
            && s4.graph("fact_hourly").unwrap().forced_by_upstream
            && s4.graph("fact_daily").unwrap().forced_by_upstream,
        "dirty dim must force both fact graphs"
    );

    println!("\nok — Pipeline IR + inflight=2 + graph skip algebra");
    Ok(())
}
