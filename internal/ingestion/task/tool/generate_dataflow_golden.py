#!/usr/bin/env python3
import argparse
import json
from pathlib import Path
from types import SimpleNamespace

from rag.svr.task_executor_refactor.dataflow_service import DataflowService


def write_json(path: Path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="Generate Python golden files from pipeline output.")
    parser.add_argument("--case-dir", required=True, help="Case directory under internal/ingestion/task/testdata/<case_id>")
    parser.add_argument("--doc-id", default="doc-1")
    parser.add_argument("--kb-id", default="kb-1")
    parser.add_argument("--doc-name", default="sample.md")
    parser.add_argument("--tenant-id", default="tenant-1")
    parser.add_argument("--task-id", default="task-1")
    parser.add_argument("--dataflow-id", default="flow-1")
    parser.add_argument("--source-file", default="")
    parser.add_argument("--file-type", default="")
    parser.add_argument("--note", default="")
    args = parser.parse_args()

    case_dir = Path(args.case_dir)
    input_path = case_dir / "input.json"
    output_dir = case_dir / "output"

    pipeline_output = json.loads(input_path.read_text(encoding="utf-8"))

    ctx = SimpleNamespace(
        doc_id=args.doc_id,
        kb_id=args.kb_id,
        name=args.doc_name,
        tenant_id=args.tenant_id,
        id=args.task_id,
        dataflow_id=args.dataflow_id,
        progress_cb=lambda **kwargs: None,
        embed_limiter=None,
        write_interceptor=None,
        recording_context=SimpleNamespace(record=lambda *args, **kwargs: None),
    )
    svc = DataflowService(ctx)

    normalized = svc._normalize_chunks(pipeline_output)
    normalized = normalized or []

    processed = json.loads(json.dumps(normalized, ensure_ascii=False))
    metadata = {}
    process_error = None
    try:
        metadata = svc._process_chunks(processed) or {}
    except Exception as exc:
        process_error = {
            "type": type(exc).__name__,
            "message": str(exc),
        }

    write_json(output_dir / "normalized_chunks.json", normalized)
    write_json(output_dir / "processed_chunks.json", processed)
    write_json(output_dir / "merged_metadata.json", metadata)
    if process_error is not None:
        write_json(output_dir / "process_error.json", process_error)

    meta = {
        "case_dir": str(case_dir),
        "source_file": args.source_file,
        "file_type": args.file_type,
        "doc_id": args.doc_id,
        "kb_id": args.kb_id,
        "doc_name": args.doc_name,
        "tenant_id": args.tenant_id,
        "task_id": args.task_id,
        "dataflow_id": args.dataflow_id,
        "note": args.note,
    }
    write_json(case_dir / "meta.json", meta)


if __name__ == "__main__":
    main()
