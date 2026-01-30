
# Data Cleaning Automation

**Purpose**: Clean messy CSV/Excel from multiple sources and output standardized, analysis-ready files.

**Features**
- Rename columns, cast types (nullable ints, strings, dates)
- Trim whitespace, lowercase/titlecase as needed
- Parse dates with multiple formats
- Fill/drop nulls, deduplicate by keys
- Clip numeric ranges and run simple validations
- Config-driven via YAML *or* use built-in defaults

## Run
```bash
# With sample data
python clean_data.py       --input ./sample/raw       --output ./sample/clean       --config ./config/cleaning.yml
```

**Outputs** are saved into `./sample/clean` with `_clean.csv` suffix.

## Sample
Input: `sample/raw/sample_customers.csv`  
Output: `sample/clean/sample_customers_clean.csv`
