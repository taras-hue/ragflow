package task

import (
	"context"
	"errors"
	"strings"

	"ragflow/internal/entity/models"
	"testing"
	"time"

	"ragflow/internal/entity"
	"ragflow/internal/service"
)

// =============================================================================
// Test helpers
// =============================================================================

func strPtr(s string) *string { return &s }

func makeTaskCtx() *TaskContext {
	return &TaskContext{
		Task: entity.Task{
			ID:    "task-1",
			DocID: "doc-1",
		},
		Doc: entity.Document{
			ID:   "doc-1",
			KbID: "kb-1",
			Name: strPtr("test-doc.pdf"),
		},
		KB: entity.Knowledgebase{
			ID:       "kb-1",
			TenantID: "tenant-1",
			EmbdID:   "embd-1",
		},
		Tenant: entity.Tenant{
			ID: "tenant-1",
		},
		ProgressFunc: func(prog float64, msg string) {},
	}
}

// =============================================================================
// NewDataflowService — constructor
// =============================================================================

func TestNewDataflowService_Basic(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	if svc == nil {
		t.Fatal("NewDataflowService returned nil")
	}
	if svc.taskCtx == nil {
		t.Error("taskCtx should not be nil")
	}
}

func TestNewDataflowService_CustomBatchSizes(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 64, 128)
	if svc.embeddingBatchSize != 64 {
		t.Errorf("embeddingBatchSize = %d, want 64", svc.embeddingBatchSize)
	}
	if svc.docBulkSize != 128 {
		t.Errorf("docBulkSize = %d, want 128", svc.docBulkSize)
	}
}

func TestNewDataflowService_WithProgressFunc(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithProgressFunc(func(prog float64, msg string) {})
	if svc.progressFunc == nil {
		t.Error("progressFunc should be set via WithProgressFunc")
	}
}

func TestNewDataflowService_DataflowID(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "my-flow-id", 0, 0)
	if svc.dataflowID != "my-flow-id" {
		t.Errorf("dataflowID = %q, want %q", svc.dataflowID, "my-flow-id")
	}
}

func TestKB_Doc_Tenant_Accessors(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	if svc.KB().ID != "kb-1" {
		t.Errorf("KB().ID = %q, want \"kb-1\"", svc.KB().ID)
	}
	if svc.Doc().ID != "doc-1" {
		t.Errorf("Doc().ID = %q, want \"doc-1\"", svc.Doc().ID)
	}
	if svc.Tenant().ID != "tenant-1" {
		t.Errorf("Tenant().ID = %q, want \"tenant-1\"", svc.Tenant().ID)
	}
}

// =============================================================================
// processChunks
// =============================================================================

func TestProcessChunks_SetsDocIDAndKBID(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello world"}}
	_ = svc.processChunks(chunks)

	if chunks[0]["doc_id"] != "doc-1" {
		t.Errorf("doc_id = %q, want \"doc-1\"", chunks[0]["doc_id"])
	}
	if kbIDs, ok := chunks[0]["kb_id"].([]string); ok {
		if len(kbIDs) != 1 || kbIDs[0] != "kb-1" {
			t.Errorf("kb_id = %v, want [\"kb-1\"]", chunks[0]["kb_id"])
		}
	} else {
		t.Errorf("kb_id should be []string, got %T", chunks[0]["kb_id"])
	}
}

func TestProcessChunks_SetsDocNameKwd(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello"}}
	_ = svc.processChunks(chunks)
	if chunks[0]["docnm_kwd"] != "test-doc.pdf" {
		t.Errorf("docnm_kwd = %q, want \"test-doc.pdf\"", chunks[0]["docnm_kwd"])
	}
}

func TestProcessChunks_SetsTimeFields(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello"}}
	_ = svc.processChunks(chunks)

	if _, ok := chunks[0]["create_time"].(string); !ok {
		t.Errorf("create_time should be string, got %T", chunks[0]["create_time"])
	}
	if _, ok := chunks[0]["create_timestamp_flt"].(float64); !ok {
		t.Errorf("create_timestamp_flt should be float64, got %T", chunks[0]["create_timestamp_flt"])
	}
}

func TestProcessChunks_GeneratesID(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello"}}
	_ = svc.processChunks(chunks)
	id, ok := chunks[0]["id"].(string)
	if !ok || id == "" {
		t.Errorf("id should be non-empty string, got %v", chunks[0]["id"])
	}
}

func TestProcessChunks_PanicOnListText(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": []any{"bad-shape"}}}
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic for list-shaped text")
		}
	}()
	_ = svc.processChunks(chunks)
}

func TestProcessChunks_PreservesExistingID(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello", "id": "existing-id"}}
	_ = svc.processChunks(chunks)
	if chunks[0]["id"] != "existing-id" {
		t.Errorf("existing id should be preserved, got %q", chunks[0]["id"])
	}
}

func TestProcessChunks_QuestionsProcessing(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello", "questions": "Q1\nQ2\nQ3"}}
	_ = svc.processChunks(chunks)

	if _, exists := chunks[0]["questions"]; exists {
		t.Error("questions key should be removed")
	}
	kwd, ok := chunks[0]["question_kwd"].([]string)
	if !ok {
		t.Fatalf("question_kwd should be []string, got %T", chunks[0]["question_kwd"])
	}
	if len(kwd) != 3 {
		t.Errorf("question_kwd len = %d, want 3", len(kwd))
	}
	if _, ok := chunks[0]["question_tks"].(string); !ok {
		t.Errorf("question_tks should be string, got %T", chunks[0]["question_tks"])
	}
}

func TestProcessChunks_KeywordsProcessing(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello", "keywords": "kw1,kw2;kw3"}}
	_ = svc.processChunks(chunks)

	if _, exists := chunks[0]["keywords"]; exists {
		t.Error("keywords key should be removed")
	}
	kwd, ok := chunks[0]["important_kwd"].([]string)
	if !ok || len(kwd) == 0 {
		t.Errorf("important_kwd should be non-empty []string, got %v", chunks[0]["important_kwd"])
	}
	if _, ok := chunks[0]["important_tks"].(string); !ok {
		t.Errorf("important_tks should be string, got %T", chunks[0]["important_tks"])
	}
}

func TestProcessChunks_SummaryProcessing(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello", "summary": "This is a summary."}}
	_ = svc.processChunks(chunks)

	if _, exists := chunks[0]["summary"]; exists {
		t.Error("summary key should be removed")
	}
	if _, ok := chunks[0]["content_ltks"].(string); !ok {
		t.Errorf("content_ltks should be string, got %T", chunks[0]["content_ltks"])
	}
	if _, ok := chunks[0]["content_sm_ltks"].(string); !ok {
		t.Errorf("content_sm_ltks should be string, got %T", chunks[0]["content_sm_ltks"])
	}
}

func TestProcessChunks_TextRenamed(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"text": "hello world"}}
	_ = svc.processChunks(chunks)

	if _, exists := chunks[0]["text"]; exists {
		t.Error("text key should be removed")
	}
	if chunks[0]["content_with_weight"] != "hello world" {
		t.Errorf("content_with_weight = %q, want \"hello world\"", chunks[0]["content_with_weight"])
	}
}

func TestProcessChunks_PreservesContentWithWeight(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{{"content_with_weight": "already set", "text": "hello"}}
	_ = svc.processChunks(chunks)
	if chunks[0]["content_with_weight"] != "already set" {
		t.Errorf("content_with_weight = %q, want \"already set\"", chunks[0]["content_with_weight"])
	}
}

func TestProcessChunks_MetadataExtraction(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{
		{"text": "hello", "metadata": map[string]any{"author": "Alice", "year": "2024"}},
	}
	meta := svc.processChunks(chunks)

	if _, exists := chunks[0]["metadata"]; exists {
		t.Error("metadata key should be removed from chunk")
	}
	if meta["author"] != "Alice" {
		t.Errorf("metadata[\"author\"] = %q, want \"Alice\"", meta["author"])
	}
}

func TestProcessChunks_MetadataMergeAcrossChunks(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	chunks := []map[string]any{
		{"text": "chunk1", "metadata": map[string]any{"author": "Alice"}},
		{"text": "chunk2", "metadata": map[string]any{"year": "2024"}},
	}
	meta := svc.processChunks(chunks)

	if meta["author"] != "Alice" {
		t.Errorf("author = %q, want \"Alice\"", meta["author"])
	}
	if meta["year"] != "2024" {
		t.Errorf("year = %v, want \"2024\"", meta["year"])
	}
}

func TestProcessChunks_NilChunks(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	meta := svc.processChunks(nil)
	if len(meta) != 0 {
		t.Errorf("metadata should be empty for nil chunks, got %v", meta)
	}
}

// =============================================================================
// embedChunks — Python: _embed_chunks (line 247)
// =============================================================================

func TestEmbedChunks_Success(t *testing.T) {
	stub := &stubDriver{}
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithGetEmbeddingModelFunc(
		func(tenantID, embdID string) (*models.EmbeddingModel, error) {
			return makeTestEmbeddingModel(stub, 100), nil
		},
	)
	chunks := []map[string]any{
		{"text": "hello"},
		{"text": "world"},
	}
	result, tc, err := svc.embedChunks(context.Background(), chunks, 5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("len = %d, want 2", len(result))
	}
	// vectors should be attached (q_*_vec keys)
	if result[0]["q_2_vec"] == nil {
		t.Errorf("expected q_2_vec in chunk[0], got keys: %v", chunkKeys(result[0]))
	}
	// token consumption should include initial + new tokens
	if tc < 5 {
		t.Errorf("token consumption should be at least the initial 5, got %d", tc)
	}
}

func TestEmbedChunks_EmptyChunks(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	result, _, err := svc.embedChunks(context.Background(), nil, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil for empty chunks, got %v", result)
	}
}

func TestEmbedChunks_ModelError(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithGetEmbeddingModelFunc(
		func(tenantID, embdID string) (*models.EmbeddingModel, error) {
			return nil, errors.New("model not found")
		},
	)
	chunks := []map[string]any{{"text": "hello"}}
	result, tc, err := svc.embedChunks(context.Background(), chunks, 10)
	if err == nil {
		t.Fatal("expected error on model error")
	}
	if !strings.Contains(err.Error(), "model not found") {
		t.Errorf("expected error containing 'model not found', got %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result on model error, got %v", result)
	}
	if tc != 10 {
		t.Errorf("token consumption should be preserved on error, got %d", tc)
	}
}

// =============================================================================
// progress
// =============================================================================

func TestProgress_CallsCallback(t *testing.T) {
	var called bool
	var lastProg float64
	var lastMsg string

	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	svc.WithProgressFunc(func(prog float64, msg string) {
		called = true
		lastProg = prog
		lastMsg = msg
	})
	svc.progress(0.82, "Start to embedding...")

	if !called {
		t.Error("progress callback was not called")
	}
	if lastProg != 0.82 {
		t.Errorf("prog = %f, want 0.82", lastProg)
	}
	if lastMsg != "Start to embedding..." {
		t.Errorf("msg = %q, want \"Start to embedding...\"", lastMsg)
	}
}

func TestProgress_NilCallbackDoesNotPanic(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	svc.progress(0.5, "test")
}

// =============================================================================
// insertChunks
// =============================================================================

func TestInsertChunks_EmptyChunks(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithInsertChunksFunc(
		func(ctx context.Context, chunks []map[string]any, baseName, datasetID string) ([]string, error) {
			return nil, nil
		},
	)
	err := svc.insertChunks(context.Background(), nil)
	if err != nil {
		t.Errorf("expected no error for nil chunks, got %v", err)
	}
}

func TestInsertChunks_BaseNameAndDatasetID(t *testing.T) {
	var capturedBaseName, capturedDatasetID string
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithInsertChunksFunc(
		func(ctx context.Context, chunks []map[string]any, baseName, datasetID string) ([]string, error) {
			capturedBaseName = baseName
			capturedDatasetID = datasetID
			return nil, nil
		},
	)
	chunks := []map[string]any{{"text": "hello"}}
	err := svc.insertChunks(context.Background(), chunks)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if capturedBaseName != "ragflow_tenant-1" {
		t.Errorf("baseName = %q, want \"ragflow_tenant-1\"", capturedBaseName)
	}
	if capturedDatasetID != "kb-1" {
		t.Errorf("datasetID = %q, want \"kb-1\"", capturedDatasetID)
	}
}

// =============================================================================
// updateDocumentMetadata
// =============================================================================

func TestUpdateDocumentMetadata_EmptyMetadata(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithDocService(&stubDocService{})
	err := svc.updateDocumentMetadata("doc-1", nil)
	if err != nil {
		t.Errorf("empty metadata should not error, got %v", err)
	}
}

func TestUpdateDocumentMetadata_MergesNewKeys(t *testing.T) {
	mds := &stubDocService{metaData: map[string]any{"existing": "old"}}
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithDocService(mds)
	err := svc.updateDocumentMetadata("doc-1", map[string]any{"new_key": "value"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mds.metaData["existing"] != "old" {
		t.Errorf("existing key should be preserved: got %q", mds.metaData["existing"])
	}
	if mds.metaData["new_key"] != "value" {
		t.Errorf("new_key = %q, want \"value\"", mds.metaData["new_key"])
	}
}

func TestUpdateDocumentMetadata_PreservesExistingKey(t *testing.T) {
	mds := &stubDocService{metaData: map[string]any{"author": "Alice"}}
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithDocService(mds)
	err := svc.updateDocumentMetadata("doc-1", map[string]any{"author": "Bob"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mds.metaData["author"] != "Alice" {
		t.Errorf("existing key should NOT be overwritten: got %q", mds.metaData["author"])
	}
}

// =============================================================================
// recordPipelineLog
// =============================================================================

func TestRecordPipelineLog(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithLogCreateFunc(
		func(log *entity.PipelineOperationLog) error { return nil },
	)
	svc.recordPipelineLog("doc-1", `{"components": {}}`)
}

// =============================================================================
// updateDocumentMetadata
// =============================================================================

// incrementChunkNum
// =============================================================================

func TestIncrementChunkNum(t *testing.T) {
	var capturedChunkNum, capturedTokenNum int
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).
		WithDocService(&stubDocService{}).
		WithIncrementKBFunc(func(kbID string, chunkNum, tokenNum int) error {
			capturedChunkNum = chunkNum
			capturedTokenNum = tokenNum
			return nil
		})
	err := svc.incrementChunkNum("doc-1", "kb-1", 10, 100, 0)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if capturedChunkNum != 10 {
		t.Errorf("KB chunkNum = %d, want 10", capturedChunkNum)
	}
	if capturedTokenNum != 100 {
		t.Errorf("KB tokenNum = %d, want 100", capturedTokenNum)
	}
}

func TestIncrementChunkNum_ProcessDuration(t *testing.T) {
	docSvc := &stubDocService{}
	calledKBFunc := false
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).
		WithDocService(docSvc).
		WithIncrementKBFunc(func(kbID string, chunkNum, tokenNum int) error {
			calledKBFunc = true
			return nil
		})
	err := svc.incrementChunkNum("doc-1", "kb-1", 5, 50, 12.5)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if docSvc.lastDocID != "doc-1" {
		t.Errorf("docID = %q, want \"doc-1\"", docSvc.lastDocID)
	}
	if docSvc.lastReq == nil {
		t.Fatal("UpdateDocument was not called")
	}
	if *docSvc.lastReq.ProcessDuration != 12.5 {
		t.Errorf("ProcessDuration = %f, want 12.5", *docSvc.lastReq.ProcessDuration)
	}
	if *docSvc.lastReq.ChunkNum != 5 {
		t.Errorf("ChunkNum = %d, want 5", *docSvc.lastReq.ChunkNum)
	}
	if *docSvc.lastReq.TokenNum != 50 {
		t.Errorf("TokenNum = %d, want 50", *docSvc.lastReq.TokenNum)
	}
	if !calledKBFunc {
		t.Error("incrementKBFunc was not called")
	}
}

// =============================================================================
// RunDataflow — Python: run_dataflow (line 94)
// =============================================================================

func TestRunDataflow_NilOutput(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	err := svc.RunDataflow(context.Background(), nil)
	if err != nil {
		t.Errorf("expected nil error for nil output, got %v", err)
	}
}

func TestRunDataflow_EmptyOutput(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithLogCreateFunc(
		func(log *entity.PipelineOperationLog) error { return nil },
	)
	err := svc.RunDataflow(context.Background(), map[string]any{})
	if err != nil {
		t.Errorf("expected nil error for empty output, got %v", err)
	}
}

func TestRunDataflow_NormalizedEmpty(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).WithLogCreateFunc(
		func(log *entity.PipelineOperationLog) error { return nil },
	)
	err := svc.RunDataflow(context.Background(), map[string]any{"markdown": ""})
	if err != nil {
		t.Errorf("expected nil error for empty normalized output, got %v", err)
	}
}

func TestRunDataflow_FullFlow(t *testing.T) {
	stub := &stubDriver{}
	var progressCalls []float64
	var progressMsgs []string
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).
		WithGetEmbeddingModelFunc(func(tenantID, embdID string) (*models.EmbeddingModel, error) {
			return makeTestEmbeddingModel(stub, 100), nil
		}).
		WithInsertChunksFunc(func(ctx context.Context, chunks []map[string]any, baseName, datasetID string) ([]string, error) {
			return nil, nil
		}).
		WithDocService(&stubDocService{}).
		WithLogCreateFunc(func(log *entity.PipelineOperationLog) error { return nil }).
		WithProgressFunc(func(prog float64, msg string) {
			progressCalls = append(progressCalls, prog)
			progressMsgs = append(progressMsgs, msg)
		})

	output := map[string]any{
		"chunks": []map[string]any{
			{"text": "hello"},
			{"text": "world"},
		},
	}
	err := svc.RunDataflow(context.Background(), output)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if len(progressCalls) < 2 {
		t.Fatalf("expected multiple progress calls, got %v", progressCalls)
	}
	if progressCalls[len(progressCalls)-1] != 1.0 {
		t.Fatalf("final progress = %v, want 1.0", progressCalls[len(progressCalls)-1])
	}
	lastMsg := progressMsgs[len(progressMsgs)-1]
	if !strings.Contains(lastMsg, "Indexing done (") || !strings.Contains(lastMsg, "Task done (") {
		t.Fatalf("final progress msg = %q, want indexing/task timing message", lastMsg)
	}
	if strings.Contains(lastMsg, "0.00s). Task done (0.00s)") {
		t.Fatalf("final progress msg should use real timing, got %q", lastMsg)
	}
}

func TestRunDataflow_AlreadyHasVectors(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).
		WithInsertChunksFunc(func(ctx context.Context, chunks []map[string]any, baseName, datasetID string) ([]string, error) {
			return nil, nil
		}).
		WithDocService(&stubDocService{}).
		WithLogCreateFunc(func(log *entity.PipelineOperationLog) error { return nil }).
		WithProgressFunc(func(prog float64, msg string) {})

	output := map[string]any{
		"chunks": []map[string]any{
			{"text": "hello", "q_768_vec": []float64{0.1, 0.2}},
		},
	}
	err := svc.RunDataflow(context.Background(), output)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestRunDataflow_ContextCanceled(t *testing.T) {
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := svc.RunDataflow(ctx, map[string]any{
		"chunks": []map[string]any{{"text": "hello"}},
	})
	if err == nil {
		t.Error("expected context canceled error")
	}
}

func TestDataflowService_Run_MainFlowWithStubs(t *testing.T) {
	stub := &stubDriver{}
	logged := false
	inserted := false
	var progressCalls []float64
	var progressMsgs []string

	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 0).
		WithLoadDSLFunc(func(ctx context.Context, dataflowID string) (string, string, error) {
			return `{"nodes":[{"id":"n1"}],"edges":[]}`, "flow-corrected", nil
		}).
		WithRunPipelineFunc(func(ctx context.Context, dsl string) (map[string]any, string, error) {
			return map[string]any{
				"chunks": []map[string]any{
					{"text": "hello world"},
				},
			}, dsl, nil
		}).
		WithGetEmbeddingModelFunc(func(tenantID, embdID string) (*models.EmbeddingModel, error) {
			return makeTestEmbeddingModel(stub, 100), nil
		}).
		WithInsertChunksFunc(func(ctx context.Context, chunks []map[string]any, baseName, datasetID string) ([]string, error) {
			inserted = true
			return nil, nil
		}).
		WithDocService(&stubDocService{}).
		WithProgressFunc(func(prog float64, msg string) {
			progressCalls = append(progressCalls, prog)
			progressMsgs = append(progressMsgs, msg)
		}).
		WithLogCreateFunc(func(log *entity.PipelineOperationLog) error {
			logged = true
			if log.PipelineID == nil || *log.PipelineID != "flow-corrected" {
				t.Fatalf("PipelineID = %v, want flow-corrected", log.PipelineID)
			}
			return nil
		})

	err := svc.Run(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !inserted {
		t.Fatal("expected insertChunks to be called")
	}
	if !logged {
		t.Fatal("expected pipeline log to be created")
	}
	if len(progressCalls) == 0 || progressCalls[len(progressCalls)-1] != 1.0 {
		t.Fatalf("expected final progress 1.0, got %v", progressCalls)
	}
	lastMsg := progressMsgs[len(progressMsgs)-1]
	if !strings.Contains(lastMsg, "Indexing done (") || !strings.Contains(lastMsg, "Task done (") {
		t.Fatalf("final progress msg = %q, want indexing/task timing message", lastMsg)
	}
}

func TestEmbedChunks_ReportsIntermediateProgress(t *testing.T) {
	stub := &stubDriver{}
	var progressCalls []float64
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 1, 0).
		WithGetEmbeddingModelFunc(func(tenantID, embdID string) (*models.EmbeddingModel, error) {
			return makeTestEmbeddingModel(stub, 100), nil
		}).
		WithProgressFunc(func(prog float64, msg string) {
			progressCalls = append(progressCalls, prog)
		})

	chunks := []map[string]any{
		{"text": "hello"},
		{"text": "world"},
	}
	_, _, err := svc.embedChunks(context.Background(), chunks, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(progressCalls) < 2 {
		t.Fatalf("expected start and intermediate progress calls, got %v", progressCalls)
	}
}

func TestInsertChunks_ReportsBatchProgress(t *testing.T) {
	var progressCalls []float64
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 0, 1).
		WithInsertChunksFunc(func(ctx context.Context, chunks []map[string]any, baseName, datasetID string) ([]string, error) {
			time.Sleep(5 * time.Millisecond)
			return nil, nil
		}).
		WithProgressFunc(func(prog float64, msg string) {
			progressCalls = append(progressCalls, prog)
		})

	chunks := []map[string]any{
		{"text": "a"},
		{"text": "b"},
	}
	if err := svc.insertChunks(context.Background(), chunks); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(progressCalls) == 0 {
		t.Fatal("expected indexing progress callbacks")
	}
}

func TestEmbedChunks_ErrorReportsNegativeProgressAndReturnsError(t *testing.T) {
	var progressCalls []float64
	svc := NewDataflowService(makeTaskCtx(), "flow-1", 1, 0).
		WithGetEmbeddingModelFunc(func(tenantID, embdID string) (*models.EmbeddingModel, error) {
			return nil, errors.New("model unavailable")
		}).
		WithProgressFunc(func(prog float64, msg string) {
			progressCalls = append(progressCalls, prog)
		})

	chunks := []map[string]any{{"text": "hello"}}
	_, _, err := svc.embedChunks(context.Background(), chunks, 0)
	if err == nil {
		t.Fatal("expected error")
	}
	if len(progressCalls) == 0 || progressCalls[len(progressCalls)-1] != -1 {
		t.Fatalf("expected final error progress -1, got %v", progressCalls)
	}
}

// =============================================================================
// Stub implementations for testing
// =============================================================================

type stubDocService struct {
	err       error
	metaData  map[string]any
	lastReq   *service.UpdateDocumentRequest
	lastDocID string
}

func (s *stubDocService) UpdateDocument(id string, req *service.UpdateDocumentRequest) error {
	s.lastDocID = id
	s.lastReq = req
	return s.err
}

func (s *stubDocService) GetDocumentMetadataByID(docID string) (map[string]any, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.metaData == nil {
		return make(map[string]any), nil
	}
	return s.metaData, nil
}

func (s *stubDocService) SetDocumentMetadata(docID string, meta map[string]any) error {
	if s.metaData == nil {
		s.metaData = make(map[string]any)
	}
	for k, v := range meta {
		s.metaData[k] = v
	}
	return s.err
}

// Compile-time checks
var (
	_ docService = (*stubDocService)(nil)
)
