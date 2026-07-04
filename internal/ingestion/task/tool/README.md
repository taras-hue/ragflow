Dataflow golden tools.

`generate_dataflow_golden.py`:
- reads `internal/ingestion/task/testdata/<case_id>/input.json`
- writes Python golden outputs under `output/`

`compare_dataflow_golden.go`:
- reads the same `input.json`
- replays the Go post-processing path
- compares with golden outputs and prints all diffs
