## Data Directory

This repository includes the local project data so reviewers can run the full workflow without collecting files separately.

- `data/raw/flight_events/` contains the extracted daily flight-event CSV files
- `data/raw/airplane_details.json` contains the aircraft reference data

The processed Parquet outputs are written to `output/` and are also intended to be versioned with the repository for reproducibility.
