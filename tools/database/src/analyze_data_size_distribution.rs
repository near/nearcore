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

#[derive(Parser)]
pub(crate) struct AnalyzeDataSizeDistributionCommand {
    /// If specified only this column will be analyzed
    #[arg(short, long)]
    column: Option<String>,

    /// Number of count sizes to output
    #[arg(short, long, default_value_t = 100)]
    top_k: usize,
}

#[derive(Clone)]
struct ColumnFamilyCountAndSize {
    number_of_pairs: usize,
    size: usize,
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
        key_sizes.sort_by(|a, b| b.1.cmp(&a.1));
        value_sizes.sort_by(|a, b| b.1.cmp(&a.1));
        let total_num_of_pairs = key_sizes.iter().map(|(_, count)| count).sum::<usize>();

        Self {
            key_sizes: key_sizes,
            value_sizes: value_sizes,
            total_num_of_pairs: total_num_of_pairs,
            column_families_data: col_families_data,
        }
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
        self.write_sizes_count(&mut std::io::stdout().lock(), sizes_count, size_count_type, top_k)
            .expect("failed to write size distribution");
    }

    fn write_sizes_count(
        &self,
        output: &mut impl std::io::Write,
        sizes_count: &[(usize, usize)],
        size_count_type: &str,
        top_k: usize,
    ) -> std::io::Result<()> {
        writeln!(output, 
            "Total number of pairs read {}\n",
            sizes_count.into_iter().map(|(_, count)| count).sum::<usize>()
        )?;

        // Print out distributions
        writeln!(output, "{} Size Distribution:", size_count_type)?;
        if self.total_num_of_pairs == 0 {
            writeln!(output, "No size statistics available for an empty distribution.\n")?;
            return Ok(());
        }
        writeln!(output, 
            "Minimum size {}: {:?}",
            size_count_type,
            sizes_count.iter().map(|(size, _)| size).min().unwrap()
        )?;
        writeln!(output, 
            "Maximum size {}: {:?}",
            size_count_type,
            sizes_count.iter().map(|(size, _)| size).max().unwrap()
        )?;
        writeln!(output, "Most occurring size {}: {:?}", size_count_type, sizes_count.first().unwrap())?;
        writeln!(output, "Least occurring size {}: {:?}", size_count_type, sizes_count.last().unwrap())?;

        let total_sizes_bytes_sum = sizes_count.iter().map(|a| a.0 * a.1).sum::<usize>();
        writeln!(output, 
            "Average size {}: {:?}",
            size_count_type,
            total_sizes_bytes_sum as f64 / self.total_num_of_pairs as f64
        )?;
        if let Some(median) = upper_median(sizes_count) {
            writeln!(output, "Median size {} {}", size_count_type, median)?;
        }
        for (size, count) in sizes_count.iter().take(top_k) {
            writeln!(output, "Size: {}, Count: {}", size, count)?;
        }
        writeln!(output)?;
        Ok(())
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
            };
            guard.insert(col_family.to_string(), column_family);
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
        results.print_results(self.top_k);

        Ok(())
    }
}

/// Return the upper middle observation for an even-sized histogram, retaining
/// the existing integer-median convention. Display ordering is independent.
fn upper_median(sizes_count: &[(usize, usize)]) -> Option<usize> {
    let total = sizes_count.iter().map(|(_, count)| count).sum::<usize>();
    if total == 0 {
        return None;
    }
    let mut by_size = sizes_count.to_vec();
    by_size.sort_unstable_by_key(|&(size, _)| size);
    let mut index = total / 2;
    for (size, count) in by_size {
        if index < count {
            return Some(size);
        }
        index -= count;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn median_is_weighted_by_count_in_size_order() {
        assert_eq!(upper_median(&[(30, 5), (10, 4), (20, 3)]), Some(20));
        assert_eq!(upper_median(&[(100, 2), (1, 2)]), Some(100));
        assert_eq!(upper_median(&[(7, 1)]), Some(7));
        assert_eq!(upper_median(&[]), None);
        assert_eq!(upper_median(&[(7, 0)]), None);
    }

    #[test]
    fn empty_distribution_can_be_printed() {
        let distribution = DataSizeDistribution::new(vec![], vec![], vec![]);
        distribution.print_results(0);
        distribution.print_results(100);
    }

    #[test]
    fn zero_display_limit_does_not_require_an_empty_histogram() {
        let distribution = DataSizeDistribution::new(
            vec![(30, 5), (10, 4), (20, 3)],
            vec![(1, 12)],
            vec![],
        );
        for top_k in [0, 1] {
            let mut output = Vec::new();
            distribution.write_sizes_count(&mut output, &distribution.key_sizes, "Key", top_k)
                .unwrap();
            let report = String::from_utf8(output).unwrap();
            assert!(report.lines().any(|line| line == "Median size Key 20"));
            assert_eq!(report.lines().filter(|line| line.starts_with("Size: ")).count(), top_k);
        }
    }
}
