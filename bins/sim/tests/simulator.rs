use sim::SimConfig;

#[test]
fn cluster_makes_progress_without_violations() {
    for seed in 1..=20 {
        let report = sim::run(&SimConfig::new(seed)).unwrap();
        assert!(report.leaders >= 1, "seed {seed}: no leader");
        assert!(report.applied > 10, "seed {seed}: {report:?}");
    }
}

#[test]
fn same_seed_gives_same_run() {
    let config = SimConfig::new(42);
    let first = sim::run(&config).unwrap();
    let second = sim::run(&config).unwrap();
    assert_eq!(first, second);

    let other = sim::run(&SimConfig::new(43)).unwrap();
    assert_ne!(first, other, "different seeds should give different runs");
}

#[test]
fn works_with_three_four_and_five_nodes() {
    for nodes in 3..=5 {
        let mut config = SimConfig::new(7);
        config.nodes = nodes;
        let report = sim::run(&config).unwrap();
        assert_eq!(report.nodes, nodes);
        assert!(report.applied > 10);
    }
}
