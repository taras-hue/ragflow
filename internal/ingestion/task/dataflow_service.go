//
//  Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

package task

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine"
	"ragflow/internal/entity"
	"ragflow/internal/entity/models"
	"ragflow/internal/service"
	"ragflow/internal/tokenizer"
	"ragflow/internal/utility"
)

type ProgressFunc func(prog float64, msg string)

type docService interface {
	UpdateDocument(id string, req *service.UpdateDocumentRequest) error
	GetDocumentMetadataByID(docID string) (map[string]any, error)
	SetDocumentMetadata(docID string, meta map[string]any) error
}

type defaultDocService struct{}

func (d *defaultDocService) UpdateDocument(id string, req *service.UpdateDocumentRequest) error {
	return nil
}

func (d *defaultDocService) GetDocumentMetadataByID(docID string) (map[string]any, error) {
	return make(map[string]any), nil
}

func (d *defaultDocService) SetDocumentMetadata(docID string, meta map[string]any) error {
	return nil
}

func encodeTexts(model *models.EmbeddingModel, texts []string) ([][]float64, int, error) {
	texts = TruncateTexts(texts, model.MaxTokens)
	config := &models.EmbeddingConfig{Dimension: 0}
	embeds, err := model.ModelDriver.Embed(model.ModelName, texts, model.APIConfig, config)
	if err != nil {
		return nil, 0, err
	}
	vecs := make([][]float64, len(embeds))
	totalTokens := 0
	for i, v := range embeds {
		vecs[i] = v.Embedding
		totalTokens += v.TokenCount
	}
	return vecs, totalTokens, nil
}

type DataflowService struct {
	taskCtx            *TaskContext
	dataflowID         string
	embeddingBatchSize int
	docBulkSize        int
	progressFunc       ProgressFunc

	docSvc                docService
	insertChunksFunc      func(ctx context.Context, chunks []map[string]any, baseName string, datasetID string) ([]string, error)
	logCreateFunc         func(log *entity.PipelineOperationLog) error
	getEmbeddingModelFunc func(tenantID, embdID string) (*models.EmbeddingModel, error)
	incrementKBFunc       func(kbID string, chunkNum, tokenNum int) error
	loadDSLFunc           func(ctx context.Context, dataflowID string) (string, string, error)
	runPipelineFunc       func(ctx context.Context, dsl string) (map[string]any, string, error)
}

func NewDataflowService(
	taskCtx *TaskContext,
	dataflowID string,
	embeddingBatchSize int,
	docBulkSize int,
) *DataflowService {
	progressFn := func(prog float64, msg string) {}
	if taskCtx != nil && taskCtx.ProgressFunc != nil {
		progressFn = taskCtx.ProgressFunc
	}
	return &DataflowService{
		taskCtx:            taskCtx,
		dataflowID:         dataflowID,
		embeddingBatchSize: embeddingBatchSize,
		docBulkSize:        docBulkSize,
		progressFunc:       progressFn,
		docSvc:             &defaultDocService{},
		insertChunksFunc: func(ctx context.Context, chunks []map[string]any, baseName string, datasetID string) ([]string, error) {
			return engine.Get().InsertChunks(ctx, chunks, baseName, datasetID)
		},
		logCreateFunc:         dao.NewPipelineOperationLogDAO().Create,
		getEmbeddingModelFunc: service.NewModelProviderService().GetEmbeddingModel,
		incrementKBFunc:       func(kbID string, chunkNum, tokenNum int) error { return nil },
		loadDSLFunc:           defaultLoadDSLStub,
		runPipelineFunc:       defaultRunPipelineStub,
	}
}

func (s *DataflowService) WithProgressFunc(fn ProgressFunc) *DataflowService {
	s.progressFunc = fn
	return s
}

func (s *DataflowService) WithInsertChunksFunc(f func(ctx context.Context, chunks []map[string]any, baseName string, datasetID string) ([]string, error)) *DataflowService {
	s.insertChunksFunc = f
	return s
}

func (s *DataflowService) WithLogCreateFunc(f func(log *entity.PipelineOperationLog) error) *DataflowService {
	s.logCreateFunc = f
	return s
}

func (s *DataflowService) WithGetEmbeddingModelFunc(f func(tenantID, embdID string) (*models.EmbeddingModel, error)) *DataflowService {
	s.getEmbeddingModelFunc = f
	return s
}

func (s *DataflowService) WithDocService(d docService) *DataflowService {
	s.docSvc = d
	return s
}

func (s *DataflowService) WithIncrementKBFunc(f func(kbID string, chunkNum, tokenNum int) error) *DataflowService {
	s.incrementKBFunc = f
	return s
}

func (s *DataflowService) WithLoadDSLFunc(f func(ctx context.Context, dataflowID string) (string, string, error)) *DataflowService {
	s.loadDSLFunc = f
	return s
}

func (s *DataflowService) WithRunPipelineFunc(f func(ctx context.Context, dsl string) (map[string]any, string, error)) *DataflowService {
	s.runPipelineFunc = f
	return s
}

func (s *DataflowService) KB() *entity.Knowledgebase { return &s.taskCtx.KB }
func (s *DataflowService) Doc() *entity.Document     { return &s.taskCtx.Doc }
func (s *DataflowService) Tenant() *entity.Tenant    { return &s.taskCtx.Tenant }

func (s *DataflowService) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	dsl, correctedID, err := s.loadDSLFunc(ctx, s.dataflowID)
	if err != nil {
		return err
	}
	if correctedID != "" {
		s.dataflowID = correctedID
	}

	pipelineOutput, pipelineDSL, err := s.runPipelineFunc(ctx, dsl)
	if err != nil {
		return err
	}

	if s.taskCtx.Doc.ID == CANVAS_DEBUG_DOC_ID {
		s.recordPipelineLog(s.taskCtx.Doc.ID, pipelineDSL)
		return nil
	}

	if err := s.RunDataflow(ctx, pipelineOutput); err != nil {
		return err
	}

	if pipelineDSL != "" {
		s.recordPipelineLog(s.taskCtx.Doc.ID, pipelineDSL)
	}
	return nil
}

func (s *DataflowService) RunDataflow(ctx context.Context, pipelineOutput map[string]any) error {
	taskStart := time.Now()
	if pipelineOutput == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	chunks := s.normalizeChunks(pipelineOutput)
	if chunks == nil {
		return nil
	}

	embeddingTokenConsumption := GetEmbeddingTokenConsumption(pipelineOutput)

	if !hasVectors(chunks) {
		var embedErr error
		chunks, embeddingTokenConsumption, embedErr = s.embedChunks(ctx, chunks, embeddingTokenConsumption)
		if embedErr != nil {
			return embedErr
		}
		if chunks == nil {
			return nil
		}
	}

	metadata := s.processChunks(chunks)

	if len(metadata) > 0 {
		if err := s.updateDocumentMetadata(s.taskCtx.Doc.ID, metadata); err != nil {
			common.Warn(fmt.Sprintf("failed to update document metadata: %v", err))
		}
	}

	indexStart := time.Now()
	s.progress(0.82, "[DOC Engine]:\nStart to index...")
	if err := s.insertChunks(ctx, chunks); err != nil {
		return err
	}

	if err := s.incrementChunkNum(s.taskCtx.Doc.ID, s.taskCtx.Doc.KbID, len(chunks), embeddingTokenConsumption, 0); err != nil {
		common.Warn(fmt.Sprintf("failed to increment chunk num: %v", err))
	}
	indexDuration := time.Since(indexStart).Seconds()
	taskDuration := time.Since(taskStart).Seconds()
	s.progress(1.0, fmt.Sprintf("Indexing done (%.2fs). Task done (%.2fs)", indexDuration, taskDuration))

	return nil
}

func (s *DataflowService) normalizeChunks(output map[string]any) []map[string]any {
	return NormalizeChunks(output)
}

func (s *DataflowService) embedChunks(ctx context.Context, chunks []map[string]any, tokenConsumption int) ([]map[string]any, int, error) {
	if len(chunks) == 0 {
		return nil, 0, nil
	}
	s.progress(0.82, "\n-------------------------------------\nStart to embedding...")
	model, err := s.getEmbeddingModel(s.taskCtx.Tenant.ID, s.taskCtx.KB.EmbdID)
	if err != nil {
		s.progress(-1, fmt.Sprintf("[ERROR]: %v", err))
		return nil, tokenConsumption, err
	}
	texts := PrepareTextsForDataflowEmbedding(chunks)
	batchSize := s.embeddingBatchSize
	if batchSize <= 0 {
		batchSize = 16
	}
	delta := 0.20 / float64(len(texts)/batchSize+1)
	prog := 0.8
	var allVects [][]float64
	for i := 0; i < len(texts); i += batchSize {
		end := i + batchSize
		if end > len(texts) {
			end = len(texts)
		}
		batch := texts[i:end]
		if lim := s.taskCtx.EmbedLimiter; lim != nil {
			if err := lim.Acquire(ctx, 1); err != nil {
				s.progress(-1, fmt.Sprintf("[ERROR]: %v", err))
				return nil, tokenConsumption, err
			}
		}
		vecs, tc, err := encodeTexts(model, batch)
		if err != nil {
			if lim := s.taskCtx.EmbedLimiter; lim != nil {
				lim.Release(1)
			}
			s.progress(-1, fmt.Sprintf("[ERROR]: %v", err))
			return nil, tokenConsumption, err
		}
		if lim := s.taskCtx.EmbedLimiter; lim != nil {
			lim.Release(1)
		}
		allVects = append(allVects, vecs...)
		tokenConsumption += tc
		prog += delta
		s.progress(prog, fmt.Sprintf("%d / %d", i+1, len(texts)/batchSize))
	}
	if len(allVects) != len(chunks) {
		panic(fmt.Sprintf("vector count mismatch: %d vs %d", len(allVects), len(chunks)))
	}
	AttachVectors(chunks, allVects)
	return chunks, tokenConsumption, nil
}

func (s *DataflowService) processChunks(chunks []map[string]any) map[string]any {
	return ProcessChunksForDataflow(
		chunks,
		s.taskCtx.Doc.ID,
		s.taskCtx.Doc.KbID,
		*s.taskCtx.Doc.Name,
		time.Now(),
	)
}

func processChunkQuestions(ck map[string]any) {
	if _, exists := ck["questions"]; !exists {
		return
	}
	if _, hasTks := ck["question_tks"]; !hasTks {
		q, _ := ck["questions"].(string)
		ck["question_kwd"] = strings.Split(q, "\n")
		tks, err := tokenizer.Tokenize(q)
		if err == nil {
			ck["question_tks"] = tks
		} else {
			ck["question_tks"] = q
		}
	}
	delete(ck, "questions")
}

func processChunkKeywords(ck map[string]any) {
	if _, exists := ck["keywords"]; !exists {
		return
	}
	if _, hasTks := ck["important_tks"]; !hasTks {
		kws, _ := ck["keywords"].(string)
		ck["important_kwd"] = SplitKeywords(kws)
		tks, err := tokenizer.Tokenize(kws)
		if err == nil {
			ck["important_tks"] = tks
		} else {
			ck["important_tks"] = kws
		}
	}
	delete(ck, "keywords")
}

func processChunkSummary(ck map[string]any) {
	if _, exists := ck["summary"]; !exists {
		return
	}
	if _, hasLtks := ck["content_ltks"]; !hasLtks {
		smmry, _ := ck["summary"].(string)
		ltks, err := tokenizer.Tokenize(smmry)
		if err == nil {
			ck["content_ltks"] = ltks
		} else {
			ck["content_ltks"] = smmry
		}
		smLtks, err := tokenizer.FineGrainedTokenize(ck["content_ltks"].(string))
		if err == nil {
			ck["content_sm_ltks"] = smLtks
		} else {
			ck["content_sm_ltks"] = ck["content_ltks"].(string)
		}
	}
	delete(ck, "summary")
}

func mergeChunkMetadata(metadata map[string]any, ck map[string]any) map[string]any {
	metaVal, exists := ck["metadata"]
	if !exists {
		return metadata
	}
	if metaMap, ok := metaVal.(map[string]any); ok {
		metadata = utility.UpdateMetadataTo(metadata, metaMap)
	}
	delete(ck, "metadata")
	return metadata
}

func processChunkPositions(ck map[string]any) {
	poss, exists := ck["positions"]
	if !exists {
		return
	}
	if positions, ok := poss.([]float64); ok {
		AddPositions(ck, positions)
	}
	delete(ck, "positions")
}

func (s *DataflowService) insertChunks(ctx context.Context, chunks []map[string]any) error {
	baseName := fmt.Sprintf("ragflow_%s", s.taskCtx.Tenant.ID)
	if len(chunks) == 0 {
		_, err := s.insertChunksFunc(ctx, chunks, baseName, s.taskCtx.Doc.KbID)
		return err
	}
	bulkSize := s.docBulkSize
	if bulkSize <= 0 {
		bulkSize = len(chunks)
	}
	for b := 0; b < len(chunks); b += bulkSize {
		end := b + bulkSize
		if end > len(chunks) {
			end = len(chunks)
		}
		if _, err := s.insertChunksFunc(ctx, chunks[b:end], baseName, s.taskCtx.Doc.KbID); err != nil {
			return err
		}
		if (b/bulkSize)%128 == 0 {
			s.progress(0.8+0.1*float64(b+1)/float64(len(chunks)), "")
		}
	}
	return nil
}

func (s *DataflowService) updateDocumentMetadata(docID string, metadata map[string]any) error {
	if len(metadata) == 0 {
		return nil
	}
	existing, err := s.docSvc.GetDocumentMetadataByID(docID)
	if err != nil {
		existing = make(map[string]any)
	}
	for k, v := range metadata {
		if _, exists := existing[k]; !exists {
			existing[k] = v
		}
	}
	return s.docSvc.SetDocumentMetadata(docID, existing)
}

func (s *DataflowService) recordPipelineLog(docID, dsl string) {
	var dslMap entity.JSONMap
	if err := json.Unmarshal([]byte(dsl), &dslMap); err != nil {
		dslMap = entity.JSONMap{"raw": dsl}
	}
	log := &entity.PipelineOperationLog{
		DocumentID: docID,
		PipelineID: &s.dataflowID,
		TaskType:   string(entity.PipelineTaskTypeParse),
		DSL:        dslMap,
	}
	if err := s.logCreateFunc(log); err != nil {
		common.Warn(fmt.Sprintf("failed to record pipeline log: %v", err))
	}
}

func (s *DataflowService) incrementChunkNum(docID, kbID string, chunkNum, tokenConsumption int, duration float64) error {
	var processDuration *float64
	if duration > 0 {
		processDuration = new(float64)
		*processDuration = duration
	}
	req := &service.UpdateDocumentRequest{
		ChunkNum:        new(int64),
		TokenNum:        new(int64),
		ProcessDuration: processDuration,
	}
	*req.ChunkNum = int64(chunkNum)
	*req.TokenNum = int64(tokenConsumption)
	if err := s.docSvc.UpdateDocument(docID, req); err != nil {
		return err
	}
	return s.incrementKBFunc(kbID, chunkNum, tokenConsumption)
}

func (s *DataflowService) progress(prog float64, msg string) {
	if s.progressFunc != nil {
		s.progressFunc(prog, msg)
	}
}

func (s *DataflowService) getEmbeddingModel(tenantID, embdID string) (*models.EmbeddingModel, error) {
	return s.getEmbeddingModelFunc(tenantID, embdID)
}

func hasVectors(chunks []map[string]any) bool {
	for _, ck := range chunks {
		for k := range ck {
			if matchQVec.MatchString(k) {
				return true
			}
		}
	}
	return false
}

var matchQVec = regexp.MustCompile(`^q_\d+_vec$`)

func defaultLoadDSLStub(ctx context.Context, dataflowID string) (string, string, error) {
	if dataflowID == "" {
		dataflowID = "stub-dataflow"
	}
	return `{"nodes":[{"id":"stub-node","type":"stub"}],"edges":[]}`, dataflowID, nil
}

func defaultRunPipelineStub(ctx context.Context, dsl string) (map[string]any, string, error) {
	return map[string]any{
		"chunks":                     []map[string]any{{"text": "stub dataflow output"}},
		EmbeddingTokenConsumptionKey: 0,
	}, dsl, nil
}
