use sim::SimConfig;

#[test]
fn no_invariant_violations_under_chaos() {
    let mut crashes = 0;
    let mut partitions = 0;
    for seed in 1..=30 {
        let report = sim::run(&SimConfig::new(seed)).unwrap();
        assert!(report.applied > 10, "seed {seed}: {report:?}");
        crashes += report.crashes;
        partitions += report.partitions;
    }
    assert!(crashes > 100, "crashes: {crashes}");
    assert!(partitions > 100, "partitions: {partitions}");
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

#[test]
fn calm_network_keeps_one_leader() {
    let mut config = SimConfig::new(3);
    config.drop_rate = 0.0;
    config.duplicate_rate = 0.0;
    config.partition_rate = 0.0;
    config.crash_rate = 0.0;
    let report = sim::run(&config).unwrap();
    assert_eq!(report.leaders, 1);
    assert_eq!(report.max_term, 1);
    assert_eq!(report.applied, report.proposed + 1);
}

#[test]
fn survives_very_bad_network() {
    for seed in 1..=5 {
        let mut config = SimConfig::new(seed);
        config.drop_rate = 0.3;
        config.duplicate_rate = 0.2;
        config.max_delay = 8;
        sim::run(&config).unwrap();
    }
}

#[test]
fn survives_frequent_crashes() {
    for seed in 1..=5 {
        let mut config = SimConfig::new(seed);
        config.crash_rate = 0.05;
        config.restart_rate = 0.1;
        let report = sim::run(&config).unwrap();
        assert!(report.crashes > 50, "{report:?}");
    }
}
