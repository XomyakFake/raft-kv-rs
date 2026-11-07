use std::process::ExitCode;

use clap::Parser;
use sim::SimConfig;

#[derive(Parser)]
#[command(about = "Deterministic simulator for the raft cluster")]
struct Args {
    #[arg(long, default_value_t = 100, help = "Сколько seed прогнать")]
    seeds: u64,

    #[arg(long, default_value_t = 1, help = "С какого seed начать")]
    first_seed: u64,

    #[arg(long, help = "Прогнать один конкретный seed")]
    seed: Option<u64>,

    #[arg(long, help = "Число узлов (по умолчанию от 3 до 5, зависит от seed)")]
    nodes: Option<usize>,

    #[arg(long, help = "Длительность одного прогона в тиках")]
    ticks: Option<u64>,

    #[arg(long, help = "Печатать события прогона (удобно вместе с --seed)")]
    trace: bool,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let seeds = match args.seed {
        Some(seed) => seed..=seed,
        None => args.first_seed..=args.first_seed + args.seeds.saturating_sub(1),
    };
    let total = seeds.clone().count();

    let mut applied = 0;
    let mut leaders = 0;
    for seed in seeds {
        let mut config = SimConfig::new(seed);
        if let Some(nodes) = args.nodes {
            config.nodes = nodes;
        }
        if let Some(ticks) = args.ticks {
            config.ticks = ticks;
        }
        config.trace = args.trace;
        match sim::run(&config) {
            Ok(report) => {
                applied += report.applied;
                leaders += report.leaders;
                if total == 1 {
                    println!("{report:#?}");
                }
            }
            Err(violation) => {
                println!("INVARIANT VIOLATED: {violation}");
                println!("reproduce with: cargo run --bin sim -- --seed {seed} --trace");
                return ExitCode::FAILURE;
            }
        }
    }
    println!("{total} seeds ok: {leaders} leaders elected, {applied} entries applied");
    ExitCode::SUCCESS
}
