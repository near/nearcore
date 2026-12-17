use crate::utils::{open_rocksdb, resolve_column};
use clap::Parser;
use near_store::DBCol;
use near_store::db::{Database, RocksDB};
use parking_lot::Mutex;
use rayon::prelude::*;
use std::collections::HashMap;
use std::path::PathBuf;
use std::println;
use std::sync::Arc;
use strum::IntoEnumIterator;

/// All sizes reported by this command are logical bytes: the lengths of the
/// raw keys and values returned by the RocksDB iterator. They are not on-disk
/// bytes, so compression, SST and index overhead, the WAL and data not yet
/// compacted away are not reflected.
#[derive(Parser)]
pub(crate) struct AnalyzeDataSizeDistributionCommand {
    /// If specified only this column will be analyzed
    #[arg(short, long)]
    column: Option<String>,

    /// Number of count sizes to output
    #[arg(short, long, default_value_t = 100)]
    top_k: usize,

    /// Emit a machine-readable JSON report instead of text. `key_bytes` and
    /// `value_bytes` are logical bytes, not on-disk bytes.
    #[arg(long)]
    json: bool,
}

#[derive(Clone)]
struct ColumnFamilyCountAndSize {
    number_of_pairs: usize,
    /// Sum of logical key lengths in bytes.
    size: usize,
    /// Sum of logical value lengths in bytes.
    value_size: usize,
}

struct DataSizeDistribution {
    key_sizes: Vec<(usize, usize)>,
    value_sizes: Vec<(usize, usize)>,
    total_num_of_pairs: usize,
    column_families_data: Vec<(String, ColumnFamilyCountAndSize)>,
}

impl DataSizeDistribution {
    fn new(
        mut key_sizes: Vec<(usize, usize)>,
        mut value_sizes: Vec<(usize, usize)>,
        col_families_data: Vec<(String, ColumnFamilyCountAndSize)>,
    ) -> Self {
        // The reason we sort here is because we want to display sorted
        // output that shows the most occurring sizes (the ones with the
        // biggest count) in descending order, to have histogram like order
        key_sizes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        value_sizes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let total_num_of_pairs = key_sizes.iter().map(|(_, count)| count).sum::<usize>();

        Self {
            key_sizes: key_sizes,
            value_sizes: value_sizes,
            total_num_of_pairs: total_num_of_pairs,
            column_families_data: col_families_data,
        }
    }

    fn json_report(&self, top_k: usize, selected_column: Option<&str>) -> serde_json::Value {
        let histogram = |sizes: &[(usize, usize)]| {
            sizes
                .iter()
                .take(top_k)
                .map(|(size, count)| serde_json::json!({"size_bytes": size, "count": count}))
                .collect::<Vec<_>>()
        };
        let bytes = |sizes: &[(usize, usize)]| {
            sizes.iter().map(|(size, count)| size * count).sum::<usize>()
        };
        let mut columns = self.column_families_data.iter().collect::<Vec<_>>();
        columns.sort_by(|a, b| a.0.cmp(&b.0));
        let columns = columns
            .into_iter()
            .map(|(name, stats)| {
                serde_json::json!({"column": name, "pairs": stats.number_of_pairs,
                "key_bytes": stats.size, "value_bytes": stats.value_size})
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "schema_version": 1,
            "selected_column": selected_column,
            "top_k": top_k,
            "pairs": self.total_num_of_pairs,
            "key_bytes": bytes(&self.key_sizes),
            "value_bytes": bytes(&self.value_sizes),
            "key_histogram": histogram(&self.key_sizes),
            "value_histogram": histogram(&self.value_sizes),
            "columns": columns,
        })
    }

    fn print_results(&self, top_k: usize) {
        self.print_column_family_data();
        self.print_sizes_count(&self.key_sizes, "Key", top_k);
        self.print_sizes_count(&self.value_sizes, "Value", top_k);
    }

    fn print_column_family_data(&self) {
        for (column_family_name, column_family_data) in &self.column_families_data {
            println!(
                "Column family {} has {} number of pairs and {} bytes size",
                column_family_name, column_family_data.number_of_pairs, column_family_data.size
            );
        }
    }

    fn print_sizes_count(
        &self,
        sizes_count: &Vec<(usize, usize)>,
        size_count_type: &str,
        top_k: usize,
    ) {
        println!(
            "Total number of pairs read {}\n",
            sizes_count.into_iter().map(|(_, count)| count).sum::<usize>()
        );

        // Print out distributions
        println!("{} Size Distribution:", size_count_type);
        println!(
            "Minimum size {}: {:?}",
            size_count_type,
            sizes_count.iter().map(|(size, _)| size).min().unwrap()
        );
        println!(
            "Maximum size {}: {:?}",
            size_count_type,
            sizes_count.iter().map(|(size, _)| size).max().unwrap()
        );
        println!("Most occurring size {}: {:?}", size_count_type, sizes_count.first().unwrap());
        println!("Least occurring size {}: {:?}", size_count_type, sizes_count.last().unwrap());

        let total_sizes_bytes_sum = sizes_count.iter().map(|a| a.0 * a.1).sum::<usize>();
        println!(
            "Average size {}: {:?}",
            size_count_type,
            total_sizes_bytes_sum as f64 / self.total_num_of_pairs as f64
        );
        let mut size_bytes_median = 0;
        let mut median_index = self.total_num_of_pairs / 2;
        for (size, count) in sizes_count.iter().take(top_k) {
            if median_index < *count {
                size_bytes_median = *size;
                break;
            } else {
                median_index -= count;
            }
        }
        println!("Median size {} {}", size_count_type, size_bytes_median);
        for (size, count) in sizes_count.iter().take(top_k) {
            println!("Size: {}, Count: {}", size, count);
        }
        println!("");
    }
}

fn read_all_pairs(db: &RocksDB, col_families: &Vec<DBCol>) -> DataSizeDistribution {
    // Initialize counters
    let key_sizes: Arc<Mutex<HashMap<usize, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    let value_sizes: Arc<Mutex<HashMap<usize, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    let column_families_data: Arc<Mutex<HashMap<String, ColumnFamilyCountAndSize>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // Iterate over key-value pairs
    let update_map = |global_map: &Arc<Mutex<HashMap<usize, usize>>>,
                      local_map: &HashMap<usize, usize>| {
        let mut global_sizes_guard = global_map.lock();
        for (key, value) in local_map {
            *global_sizes_guard.entry(*key).or_insert(0) += *value;
        }
    };
    col_families.par_iter().for_each(|col_family| {
        let mut local_key_sizes: HashMap<usize, usize> = HashMap::new();
        let mut local_value_sizes: HashMap<usize, usize> = HashMap::new();

        for (key, value) in db.iter_raw_bytes(*col_family) {
            // Count key sizes
            let key_len = key.len();
            *local_key_sizes.entry(key_len).or_insert(0) += 1;

            // Count value sizes
            let value_len = value.len();
            *local_value_sizes.entry(value_len).or_insert(0) += 1;
        }

        {
            let mut guard = column_families_data.lock();
            let column_number_of_pairs = local_key_sizes.values().sum::<usize>();
            let column_size =
                local_key_sizes.iter().map(|(&size, &count)| size * count).sum::<usize>();
            let column_family = ColumnFamilyCountAndSize {
                number_of_pairs: column_number_of_pairs,
                size: column_size,
                value_size: local_value_sizes.iter().map(|(&size, &count)| size * count).sum(),
            };
            guard.insert(<&str>::from(col_family).to_string(), column_family);
        }

        update_map(&key_sizes, &local_key_sizes);
        update_map(&value_sizes, &local_value_sizes);
    });

    let key_sizes: Vec<(usize, usize)> = key_sizes.lock().clone().into_iter().collect();
    let value_sizes: Vec<(usize, usize)> = value_sizes.lock().clone().into_iter().collect();
    let column_families: Vec<(String, ColumnFamilyCountAndSize)> =
        column_families_data.lock().clone().into_iter().collect();

    DataSizeDistribution::new(key_sizes, value_sizes, column_families)
}

fn get_column_families(input_col: &Option<String>) -> anyhow::Result<Vec<DBCol>> {
    match input_col {
        Some(column_name) => Ok(vec![resolve_column(column_name)?]),
        None => Ok(DBCol::iter().collect()),
    }
}

impl AnalyzeDataSizeDistributionCommand {
    pub(crate) fn run(&self, home: &PathBuf) -> anyhow::Result<()> {
        let db = open_rocksdb(home, near_store::Mode::ReadOnly)?;
        let column_families = get_column_families(&self.column)?;
        let results = read_all_pairs(&db, &column_families);
        if self.json {
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &results.json_report(self.top_k, self.column.as_deref())
                )?
            );
        } else {
            results.print_results(self.top_k);
        }

        Ok(())
    }
}

#[cfg(test)]
mod json_tests {
    use super::*;

    #[test]
    fn report_keeps_full_totals_with_deterministic_top_k() {
        let distribution = DataSizeDistribution::new(vec![(2, 2), (1, 2)], vec![(3, 4)], vec![]);
        let report = distribution.json_report(1, Some("State"));
        assert_eq!(report["pairs"], 4);
        assert_eq!(report["key_bytes"], 6);
        assert_eq!(report["value_bytes"], 12);
        assert_eq!(report["key_histogram"], serde_json::json!([{"size_bytes":1,"count":2}]));
        assert_eq!(report["selected_column"], "State");
    }

    #[test]
    fn report_sorts_columns_and_preserves_independent_byte_counts() {
        let distribution = DataSizeDistribution::new(
            vec![(2, 2), (3, 1)],
            vec![(5, 2), (7, 1)],
            vec![
                (
                    "Zeta".to_string(),
                    ColumnFamilyCountAndSize { number_of_pairs: 1, size: 3, value_size: 7 },
                ),
                (
                    "Alpha".to_string(),
                    ColumnFamilyCountAndSize { number_of_pairs: 2, size: 4, value_size: 10 },
                ),
            ],
        );
        let report = distribution.json_report(1, None);
        assert_eq!(
            report["columns"],
            serde_json::json!([
                {"column": "Alpha", "pairs": 2, "key_bytes": 4, "value_bytes": 10},
                {"column": "Zeta", "pairs": 1, "key_bytes": 3, "value_bytes": 7},
            ])
        );
    }

    #[test]
    fn empty_report_is_valid_json() {
        let report = DataSizeDistribution::new(vec![], vec![], vec![]).json_report(0, None);
        assert_eq!(report["pairs"], 0);
        assert_eq!(report["key_histogram"], serde_json::json!([]));
        assert!(report["selected_column"].is_null());
    }
}
