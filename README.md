
# Data Projects Pack (Cleaning + API Pipeline)

This pack includes two ready-to-run, human-friendly data utilities:

1. **Data Cleaning Automation** (`data-cleaning-automation/`)
   - Batch-clean CSV/Excel with rename, typing, date parsing, dedupes, validation.
   - Config-driven via YAML or use baked-in defaults.

2. **API Data Extraction Pipeline** (`api-data-pipeline/`)
   - Robust REST extractor with auth, pagination, retries, and incremental loads.
   - Normalizes JSON to tidy tables and writes CSV/Parquet.

## Quick Start

```bash
# (Optional) Create a virtual environment
python -m venv .venv && source .venv/bin/activate  # Windows: .venv\Scripts\activate

# Install base dependencies
pip install -r requirements.txt
```

### 1) Run the Cleaner
```bash
python data-cleaning-automation/clean_data.py       --input data-cleaning-automation/sample/raw       --output data-cleaning-automation/sample/clean       --config data-cleaning-automation/config/cleaning.yml
```

### 2) Run the API Pipeline (example)
```bash
export API_TOKEN="demo-token"  # or set API_KEY
python api-data-pipeline/api_pipeline.py       --base_url https://api.example.com       --endpoint /v1/customers       --output api-data-pipeline/sample/customers.parquet       --params "status=active"       --per_page 200       --data_path "data.items"
```

> Replace base_url/endpoint/params with your target API. For cursor pagination, pass `--next_key`.

---

**Author**: Jude Olisa Radebe  
**License**: MIT (optional; update as you prefer)
