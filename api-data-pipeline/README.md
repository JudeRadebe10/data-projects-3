
# API Data Extraction Pipeline

**Purpose**: Pull data reliably from REST APIs (auth, pagination, retries), normalize to tabular format, and save to CSV/Parquet. Supports incremental loads via watermark.

## Run (examples)
```bash
export API_TOKEN="demo-token"

# Page/per_page pagination
python api_pipeline.py       --base_url https://api.example.com       --endpoint /v1/customers       --output ./sample/customers.parquet       --params "status=active"       --per_page 300       --data_path "data.items"

# Cursor pagination
python api_pipeline.py       --base_url https://api.example.com       --endpoint /v2/events       --output ./sample/events.csv       --format csv       --next_key next       --data_path "data"
```

**Notes**
- Set `API_TOKEN` or `API_KEY` as env vars depending on the API.
- `--data_path` is the JSON path to the array of items (dot notation).
- Watermark is stored in `./state/watermark.txt` and sent as `updated_since` by default.
