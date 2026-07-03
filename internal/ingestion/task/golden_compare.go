package task

import (
	"time"
)

// GoldenDataflowResult is the structured output used by the local golden tools.
type GoldenDataflowResult struct {
	NormalizedChunks []map[string]any `json:"normalized_chunks"`
	ProcessedChunks  []map[string]any `json:"processed_chunks"`
	MergedMetadata   map[string]any   `json:"merged_metadata"`
}

// ProcessPipelineOutputForGolden replays the deterministic dataflow post-processing
// steps from a pipeline.run()-style output without embedding or external writes.
func ProcessPipelineOutputForGolden(
	pipelineOutput map[string]any,
	docID string,
	kbID string,
	docName string,
) GoldenDataflowResult {
	normalized := NormalizeChunks(pipelineOutput)
	if normalized == nil {
		normalized = []map[string]any{}
	}

	processed := deepCopyChunks(normalized)
	metadata := ProcessChunksForDataflow(processed, docID, kbID, docName, time.Now())
	if metadata == nil {
		metadata = map[string]any{}
	}

	return GoldenDataflowResult{
		NormalizedChunks: normalized,
		ProcessedChunks:  processed,
		MergedMetadata:   metadata,
	}
}

// ProcessChunksForDataflow mutates chunks into the pre-index structure used by
// dataflow and returns merged metadata.
func ProcessChunksForDataflow(
	chunks []map[string]any,
	docID string,
	kbID string,
	docName string,
	now time.Time,
) map[string]any {
	if chunks == nil {
		return nil
	}
	metadata := make(map[string]any)
	timeStr := now.Format("2006-01-02 15:04:05")
	timestamp := float64(now.UnixMicro()) / 1e6

	for _, ck := range chunks {
		ck["doc_id"] = docID
		ck["kb_id"] = []string{kbID}
		ck["docnm_kwd"] = docName
		ck["create_time"] = timeStr
		ck["create_timestamp_flt"] = timestamp

		if _, exists := ck["id"]; !exists {
			text := MustGetChunkTextString(ck, "ProcessChunksForDataflow")
			ck["id"] = ChunkID(text, docID)
		}

		processChunkQuestions(ck)
		processChunkKeywords(ck)
		processChunkSummary(ck)
		metadata = mergeChunkMetadata(metadata, ck)
		RenameTextToContentWithWeight(ck)
		processChunkPositions(ck)
	}
	return metadata
}
