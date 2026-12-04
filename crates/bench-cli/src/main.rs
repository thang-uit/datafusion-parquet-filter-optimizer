//! One isolated DataFusion invocation. Python orchestrates repetitions and peers.

use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use datafusion::{
    arrow::{array::Array, util::display::array_value_to_string},
    execution::{runtime_env::RuntimeEnvBuilder, session_state::SessionStateBuilder},
    physical_plan::{collect, display::DisplayableExecutionPlan},
    prelude::*,
    sql::parser::DFParser,
};
use datafusion_filter::{DecisionLog, FilterOptimizer};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Instant,
};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Strategy {
    Default,
    On,
    Off,
    Adaptive,
    /// Fixed-size batch ablation without the custom filter-selection rule.
    Batched,
}

#[derive(Parser)]
#[command(about = "Execute SQL with the pinned DataFusion engine and emit actual measurements")]
struct Args {
    #[arg(long)]
    manifest: PathBuf,
    #[arg(long)]
    sql: PathBuf,
    #[arg(long, value_enum, default_value = "default")]
    strategy: Strategy,
    #[arg(long, default_value_t = 4)]
    threads: usize,
    #[arg(long, default_value_t = 1024)]
    memory_mib: usize,
    #[arg(long)]
    output: Option<PathBuf>,
    /// Override model parameters with a JSON object; retain this file with results.
    #[arg(long)]
    model: Option<PathBuf>,
    /// Inspect planning (including bounded predictor probes), without collecting results.
    #[arg(long)]
    plan_only: bool,
}

#[derive(Deserialize)]
struct Manifest {
    tables: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct Output {
    engine: &'static str,
    version: &'static str,
    strategy: String,
    threads: usize,
    memory_mib: usize,
    registration_ms: f64,
    planning_ms: f64,
    execution_ms: f64,
    total_ms: f64,
    columns: Vec<String>,
    column_types: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
    logical_plan: String,
    physical_plan: String,
    decisions: Vec<datafusion_filter::ScanDecision>,
    plan_only: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.threads > 0 && args.memory_mib > 0,
        "threads and memory must be positive"
    );
    // The same compute-thread budget is used by Tokio and DataFusion.
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.threads)
        .enable_all()
        .build()?
        .block_on(run(args))
}

async fn run(args: Args) -> Result<()> {
    let manifest: Manifest = serde_json::from_slice(&fs::read(&args.manifest)?)?;
    let sql = fs::read_to_string(&args.sql)?;
    let parameters = if let Some(path) = &args.model {
        serde_json::from_slice(&fs::read(path)?)?
    } else {
        // The direct Rust CLI and the Python runner share the same current model.
        serde_json::from_str(include_str!("../../../configs/model.json"))?
    };
    let decisions: DecisionLog = Arc::new(Mutex::new(Vec::new()));
    let started = Instant::now();
    let mut config = SessionConfig::new().with_target_partitions(args.threads);
    match args.strategy {
        Strategy::On => config.options_mut().execution.parquet.pushdown_filters = true,
        Strategy::Off | Strategy::Adaptive => {
            config.options_mut().execution.parquet.pushdown_filters = false
        }
        Strategy::Default => {} // Preserve the release default, not our assumptions.
        Strategy::Batched => {
            config = config.with_batch_size(32768);
        }
    }
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(args.memory_mib * 1024 * 1024, 1.0)
        .build_arc()?;
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features();
    if matches!(args.strategy, Strategy::Adaptive) {
        builder = builder.with_physical_optimizer_rule(Arc::new(FilterOptimizer::new(
            parameters,
            Arc::clone(&decisions),
        )));
    }
    let ctx = SessionContext::new_with_state(builder.build());
    for (name, path) in manifest.tables {
        // Resolve data paths relative to the manifest, so a clone is portable.
        let path = if PathBuf::from(&path).is_absolute() {
            PathBuf::from(path)
        } else {
            args.manifest
                .parent()
                .context("manifest has no parent")?
                .join(path)
        };
        let path = path
            .canonicalize()
            .with_context(|| format!("table {name}: {}", path.display()))?;
        ctx.register_parquet(
            &name,
            path.to_str().context("non-UTF8 path")?,
            ParquetReadOptions::default(),
        )
        .await?;
    }
    let registration_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut planning_ms = 0.0;
    let mut execution_ms = 0.0;
    let mut columns = Vec::new();
    let mut column_types = Vec::new();
    let mut rows = Vec::new();
    let mut logical_plan = String::new();
    let mut physical_plan = String::new();
    // Q15 uses CREATE VIEW / SELECT / DROP VIEW. Parse statements properly,
    // execute all, and retain the last non-empty relational result.
    let parse_started = Instant::now();
    let statements = DFParser::parse_sql(&sql)?;
    planning_ms += parse_started.elapsed().as_secs_f64() * 1000.0;
    for statement in statements {
        let t = Instant::now();
        let df = ctx.sql(&statement.to_string()).await?;
        planning_ms += t.elapsed().as_secs_f64() * 1000.0;
        // Keep a snapshot for diagnostics, but never charge plan formatting to
        // query planning. Every DataFusion strategy uses the same timing scope.
        let logical = df.logical_plan().clone();
        let t = Instant::now();
        let plan = df.create_physical_plan().await?;
        planning_ms += t.elapsed().as_secs_f64() * 1000.0;
        if args.plan_only {
            logical_plan = logical.display_indent().to_string();
            physical_plan = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            continue;
        }
        let t = Instant::now();
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        execution_ms += t.elapsed().as_secs_f64() * 1000.0;
        if !plan.schema().fields().is_empty() {
            columns = plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            column_types = plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.data_type().to_string())
                .collect();
            ensure!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>() <= 100_000,
                "query returns >100000 rows; use an aggregate workload to bound result materialization"
            );
            rows.clear();
            for batch in batches {
                for i in 0..batch.num_rows() {
                    rows.push(
                        batch
                            .columns()
                            .iter()
                            .map(|a| {
                                if a.is_null(i) {
                                    Ok(None)
                                } else {
                                    array_value_to_string(a, i).map(Some)
                                }
                            })
                            .collect::<std::result::Result<Vec<_>, _>>()?,
                    );
                }
            }
            logical_plan = logical.display_indent().to_string();
            physical_plan = DisplayableExecutionPlan::with_metrics(plan.as_ref())
                .indent(true)
                .to_string();
        }
    }
    // Serialization/display time is excluded. Query materialization is included.
    let total_ms = registration_ms + planning_ms + execution_ms;
    let result = Output {
        engine: "datafusion",
        version: datafusion::DATAFUSION_VERSION,
        strategy: format!("{:?}", args.strategy).to_lowercase(),
        threads: args.threads,
        memory_mib: args.memory_mib,
        registration_ms,
        planning_ms,
        execution_ms,
        total_ms,
        columns,
        column_types,
        rows,
        logical_plan,
        physical_plan,
        decisions: decisions
            .lock()
            .map_err(|_| anyhow::anyhow!("decision log poisoned"))?
            .clone(),
        plan_only: args.plan_only,
    };
    let json = serde_json::to_string_pretty(&result)?;
    if let Some(path) = args.output {
        fs::write(path, json)?;
    } else {
        println!("{json}");
    }
    Ok(())
}
