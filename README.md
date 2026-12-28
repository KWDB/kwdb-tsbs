# KWDB-TSBS

## Overview
kwdb-tsbs is an open-source high-performance time-series database benchmarking tool adapted from Timescale/tsbs, 
providing complete support for data generation, loading, and query testing specifically tailored for KWDB.

## Key Features
- **Data Generation**: Customizable device count, time range, and sampling interval
- **Efficient Data Loading**: Optimized bulk loading tool for KWDB
- **Query Benchmarks**: Standard time-series query templates
- **Automated Testing**: One-click end-to-end benchmarking workflow

## Building from Source
1. Clone repository
```bash
git clone https://gitee.com/kwdb/kwdb-tsbs.git
cd kwdb-tsbs
```

2. Build application
```bash
make
```

Generated Binaries
```bash
kwdb-tsbs/
└── bin/
    ├── tsbs_generate_data      # Data generator
    ├── tsbs_load_kwdb          # Data loader
    ├── tsbs_generate_queries   # Query generator
    └── tsbs_run_queries_kwdb   # Query executor
```

## Automated Testing Script
* Recommended configuration

| component | Specification        |
|:----------|:---------------------|
| CPU       | 16-core              |
| Memory    | 32 GB                |
| Storage   | SSD                  |
| OS        | ubuntu20.04   x86_64 |
* Script location
```bash
kwdb-tsbs/scripts/tsbs_kwdb.sh
```

* Execute script
 ```bash
workspace="$GOPATH/src/gitee.com/kwdb" scripts/tsbs_kwdb.sh
```
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;parameter description<br>
&nbsp;&nbsp;&nbsp;&nbsp;workspace：The path to the KWDB working directory. For more parameter configurations of automated testing scripts, please refer to the detailed annotation instructions in the script file.
* Example output with the default settings
```text
kwdb-tsbs/
├── load_data/          # Generated data for loading
├── query_data/
│   └── scale100/       # Generated queries for 100 devices
└── reports/
    └── 2026_0101_120000_scale100_cluster1_insertdirect_insert_wal0_replica1_dop8/
        ├── load_result/   # Load benchmark logs
        └── query_result/  # Query benchmark logs
```

The script stores queries in `query_data/scale${scale}/` and names each report directory using the following pattern. The timestamp uses `YYYY_MMDD_HHMMSS`. If `insert_direct` is unset, it expands to an empty string.

```text
${time}_scale${scale}_cluster${cluster_node_num}_insertdirect${insert_direct}_${insert_type}_wal${wal}_replica${replica_mode}_dop${parallel_degree}
```

* Notes
  * Ensure kwdb-tsbs and all dependencies are properly installed
  * Grant execute permission: chmod +x scripts/tsbs_kwdb.sh
  * Refer to script comments for parameter configurations

## Documentation
* KWDB Technical Specifications - Detailed parameters and usage guide:<br>
  kwdb_zh.md [(supplemental docs)](docs/kwdb_zh.md)
* Generic Benchmarking Framework - Cross-database testing methodology<br>
  README.md [(supplemental docs)](docs/README.md)

## License
This project is developed based on [timescale/tsbs](https://github.com/timescale/tsbs)  under MIT License, retain the original project copyright statement and extend the MIT license.

## Core Enhancements
* New Features
  * Full KWDB support implementation
  * Automated testing scripts for KWDB

* Documentation
  * Added bilingual (Chinese/English) README documentation