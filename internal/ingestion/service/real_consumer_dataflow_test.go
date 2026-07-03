//go:build integration
// +build integration

package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine/nats"
	"ragflow/internal/entity"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestRealConsumer_DataflowMessageRoutesToExecuteTask(t *testing.T) {
	natsEngine := nats.NewNatsEngine("localhost", 4222)
	if err := natsEngine.Init(); err != nil {
		t.Fatalf("NATS Init: %v", err)
	}
	if err := natsEngine.InitConsumer("tasks.>"); err != nil {
		t.Fatalf("InitConsumer: %v", err)
	}

	for {
		handles, _ := natsEngine.GetMessages(1)
		if len(handles) == 0 {
			break
		}
		_ = handles[0].Ack()
	}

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

	pipelineID := "flow-queue-1"
	if err := db.Create(&entity.Tenant{
		ID:     "tenant-q-1",
		LLMID:  "gpt-4",
		Status: strPtr("1"),
	}).Error; err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	if err := db.Create(&entity.Knowledgebase{
		ID:           "kb-q-1",
		TenantID:     "tenant-q-1",
		EmbdID:       "embd-q-1",
		Status:       strPtr("1"),
		ParserConfig: entity.JSONMap{},
	}).Error; err != nil {
		t.Fatalf("create kb: %v", err)
	}
	if err := db.Create(&entity.Document{
		ID:           "doc-q-1",
		KbID:         "kb-q-1",
		Name:         strPtr("queue-dataflow.pdf"),
		ParserID:     "naive",
		ParserConfig: entity.JSONMap{},
		PipelineID:   &pipelineID,
		Status:       strPtr("1"),
	}).Error; err != nil {
		t.Fatalf("create document: %v", err)
	}
	if err := db.Create(&entity.Task{
		ID:       "ingest-q-1",
		DocID:    "doc-q-1",
		TaskType: "dataflow",
		FromPage: 0,
		ToPage:   100000,
	}).Error; err != nil {
		t.Fatalf("create task: %v", err)
	}

	ingestionTask := &entity.IngestionTask{
		ID:         "ingest-q-1",
		UserID:     "u1",
		DocumentID: "doc-q-1",
		DatasetID:  "kb-q-1",
		Status:     common.CREATED,
	}
	if err := db.Create(ingestionTask).Error; err != nil {
		t.Fatalf("create ingestion task: %v", err)
	}

	payload, _ := json.Marshal(common.TaskMessage{
		TaskID:   ingestionTask.ID,
		TaskType: common.TaskTypeIngestionTask,
	})
	if err := natsEngine.PublishTask("tasks.RAGFLOW", payload); err != nil {
		t.Fatalf("PublishTask: %v", err)
	}

	handles, err := natsEngine.GetMessages(1)
	if err != nil {
		t.Fatalf("GetMessages: %v", err)
	}
	if len(handles) != 1 {
		t.Fatalf("expected 1 message, got %d", len(handles))
	}
	taskHandle := handles[0]
	taskMsg := taskHandle.GetMessage()
	if taskMsg.TaskID != ingestionTask.ID {
		t.Fatalf("message task ID = %s, want %s", taskMsg.TaskID, ingestionTask.ID)
	}
	if taskMsg.TaskType != common.TaskTypeIngestionTask {
		t.Fatalf("message task type = %s, want %s", taskMsg.TaskType, common.TaskTypeIngestionTask)
	}

	ingestionTaskDAO := dao.NewIngestionTaskDAO()
	task, err := ingestionTaskDAO.SetRunningByIngestor(taskMsg.TaskID)
	if err != nil {
		if errors.Is(err, common.ErrTaskNotFound) {
			t.Fatalf("task not found after publish: %s", taskMsg.TaskID)
		}
		t.Fatalf("SetRunningByIngestor: %v", err)
	}
	if task.Status != common.RUNNING {
		t.Fatalf("task status after SetRunningByIngestor = %s, want %s", task.Status, common.RUNNING)
	}

	ingestor := NewIngestor("queue-test", 1, []string{"pdf"})
	var routedToDataflow bool
	var progressEvents []string
	ingestor.runDocumentTask = func(ctx context.Context, ingestionTask *entity.IngestionTask, progressFn func(float64, string)) error {
		routedToDataflow = true
		progressFn(0.82, "mock queue dataflow start")
		progressFn(1.0, "mock queue dataflow done")
		progressEvents = append(progressEvents, "0.82:mock queue dataflow start", "1.00:mock queue dataflow done")
		return nil
	}

	taskCtx := &TaskContext{
		Ctx:        context.Background(),
		CancelFunc: func() {},
		Task:       task,
		TaskHandle: taskHandle,
	}

	ingestor.executeTask(taskCtx)

	if !routedToDataflow {
		t.Fatal("expected executeTask to route queue-consumed dataflow task to runDocumentTask")
	}
	if taskCtx.Progress != 100 {
		t.Fatalf("taskCtx.Progress = %d, want 100", taskCtx.Progress)
	}
	if len(progressEvents) != 2 {
		t.Fatalf("progressEvents = %v, want 2 events", progressEvents)
	}
	if err := taskHandle.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	finalTask, err := ingestionTaskDAO.GetByID(task.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if finalTask.Status != common.COMPLETED {
		t.Fatalf("final status = %s, want %s", finalTask.Status, common.COMPLETED)
	}
}
