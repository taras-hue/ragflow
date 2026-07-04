package service

import (
	"context"
	"testing"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestExecuteTask_DataflowRoutesToTaskHandler(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(
		&entity.IngestionTask{},
		&entity.IngestionTaskLog{},
		&entity.Task{},
		&entity.Document{},
		&entity.Knowledgebase{},
		&entity.Tenant{},
	); err != nil {
		t.Fatalf("auto-migrate: %v", err)
	}

	origDB := dao.DB
	dao.DB = db
	t.Cleanup(func() { dao.DB = origDB })

	pipelineID := "flow-1"
	if err := db.Create(&entity.Tenant{
		ID:     "tenant-1",
		LLMID:  "gpt-4",
		Status: strPtr("1"),
	}).Error; err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	if err := db.Create(&entity.Knowledgebase{
		ID:           "kb-1",
		TenantID:     "tenant-1",
		EmbdID:       "embd-1",
		Status:       strPtr("1"),
		ParserConfig: entity.JSONMap{},
	}).Error; err != nil {
		t.Fatalf("create kb: %v", err)
	}
	if err := db.Create(&entity.Document{
		ID:           "doc-1",
		KbID:         "kb-1",
		Name:         strPtr("verify-dataflow.pdf"),
		ParserID:     "naive",
		ParserConfig: entity.JSONMap{},
		PipelineID:   &pipelineID,
		Status:       strPtr("1"),
	}).Error; err != nil {
		t.Fatalf("create doc: %v", err)
	}
	if err := db.Create(&entity.Task{
		ID:       "task-1",
		DocID:    "doc-1",
		TaskType: "dataflow",
		FromPage: 0,
		ToPage:   100000,
	}).Error; err != nil {
		t.Fatalf("create task: %v", err)
	}
	if err := db.Create(&entity.IngestionTask{
		ID:         "task-1",
		UserID:     "u1",
		DocumentID: "doc-1",
		DatasetID:  "kb-1",
		Status:     common.RUNNING,
	}).Error; err != nil {
		t.Fatalf("create ingestion task: %v", err)
	}

	ingestor := NewIngestor("test", 1, []string{"pdf"})
	var routedToDataflow bool
	var gotTaskID string
	var gotProgress []float64
	var gotMsgs []string
	ingestor.runDocumentTask = func(ctx context.Context, ingestionTask *entity.IngestionTask, progressFn func(float64, string)) error {
		routedToDataflow = true
		gotTaskID = ingestionTask.ID
		progressFn(0.82, "mock dataflow start")
		progressFn(1.0, "mock dataflow done")
		gotProgress = append(gotProgress, 82, 100)
		gotMsgs = append(gotMsgs, "mock dataflow start", "mock dataflow done")
		return nil
	}
	ingestor.storageImpl = &mockStorage{
		data: map[string][]byte{
			"/unused": []byte("unused"),
		},
	}
	ingestor.documentDAO = &mockDocDAO{
		docs: map[string]*entity.Document{
			"doc-1": testDoc("doc-1", "pdf", ".pdf"),
		},
	}

	taskCtx := &TaskContext{
		Ctx:  context.Background(),
		Task: &entity.IngestionTask{ID: "task-1", DocumentID: "doc-1", DatasetID: "kb-1", Status: common.RUNNING},
	}

	ingestor.executeTask(taskCtx)

	if !routedToDataflow {
		t.Fatal("expected executeTask to route dataflow task to runDocumentTask")
	}
	if gotTaskID != "task-1" {
		t.Fatalf("runDocumentTask got task ID %q, want %q", gotTaskID, "task-1")
	}
	if taskCtx.Progress != 100 {
		t.Fatalf("taskCtx.Progress = %d, want 100", taskCtx.Progress)
	}
	finalTask, err := dao.NewIngestionTaskDAO().GetByID("task-1")
	if err != nil {
		t.Fatalf("load final ingestion task: %v", err)
	}
	if finalTask.Status != common.COMPLETED {
		t.Fatalf("final status = %s, want %s", finalTask.Status, common.COMPLETED)
	}
	if len(gotProgress) != 2 || gotProgress[0] != 82 || gotProgress[1] != 100 {
		t.Fatalf("gotProgress = %v, want [82 100]", gotProgress)
	}
	if len(gotMsgs) != 2 || gotMsgs[1] != "mock dataflow done" {
		t.Fatalf("gotMsgs = %v, want final message %q", gotMsgs, "mock dataflow done")
	}
}
