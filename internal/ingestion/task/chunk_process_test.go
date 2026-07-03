package task

import (
	"math"
	"testing"
)

// =============================================================================
// TruncateTexts — Python: tiktoken.cl100k_base token-level truncation
// =============================================================================

func TestTruncateTexts_TokenLevel(t *testing.T) {
	// Python: enc.encode("hello world") → [15339, 1917] (2 tokens)
	// With maxLength=12, safeMax=2, both tokens fit → unchanged
	result := TruncateTexts([]string{"hello world"}, 12)
	if len(result) != 1 {
		t.Fatalf("len = %d, want 1", len(result))
	}
	if result[0] != "hello world" {
		t.Errorf("with safeMax=2, 'hello world' (2 tokens) should fit, got %q", result[0])
	}
}

func TestTruncateTexts_TruncatesByToken(t *testing.T) {
	// Python: with safeMax=1, keep only 1 token → shorter than original
	result := TruncateTexts([]string{"hello world"}, 11)
	// safeMax = 11-10 = 1, keeps only 1 token
	if len(result[0]) >= len("hello world") || len(result[0]) == 0 {
		t.Errorf("safeMax=1 should produce shorter output, got %q", result[0])
	}
}

func TestTruncateTexts_EmptyText(t *testing.T) {
	result := TruncateTexts([]string{""}, 100)
	if len(result) != 1 || result[0] != "" {
		t.Errorf("empty text should remain empty, got %q", result[0])
	}
}

func TestTruncateTexts_NilInput(t *testing.T) {
	result := TruncateTexts(nil, 100)
	if result != nil {
		t.Errorf("expected nil for nil input, got %v", result)
	}
}

func TestTruncateTexts_EmptySlice(t *testing.T) {
	result := TruncateTexts([]string{}, 100)
	if len(result) != 0 {
		t.Errorf("expected empty slice, got len=%d", len(result))
	}
}

func TestTruncateTexts_MultipleTexts(t *testing.T) {
	texts := []string{"hello world", "short"}
	result := TruncateTexts(texts, 100)
	if len(result) != 2 {
		t.Fatalf("len = %d, want 2", len(result))
	}
	if result[0] != "hello world" {
		t.Errorf("first text should be unchanged")
	}
	if result[1] != "short" {
		t.Errorf("second text should be unchanged")
	}
}

// =============================================================================
// SplitQuestions — Python: str.split("\n"), keeps empty strings
// =============================================================================

func TestSplitQuestions_Basic(t *testing.T) {
	result := SplitQuestions("Q1\nQ2\nQ3")
	if len(result) != 3 {
		t.Fatalf("len = %d, want 3", len(result))
	}
	if result[0] != "Q1" || result[1] != "Q2" || result[2] != "Q3" {
		t.Errorf("got %v, want [Q1 Q2 Q3]", result)
	}
}

func TestSplitQuestions_Empty(t *testing.T) {
	result := SplitQuestions("")
	// Python: "".split("\n") → [""]
	if len(result) != 1 || result[0] != "" {
		t.Errorf("got %v, want [\"\"]", result)
	}
}

func TestSplitQuestions_TrailingNewline(t *testing.T) {
	result := SplitQuestions("Q1\nQ2\n")
	// Python: "Q1\nQ2\n".split("\n") → ["Q1", "Q2", ""]
	if len(result) != 3 {
		t.Fatalf("len = %d, want 3, got %v", len(result), result)
	}
	if result[2] != "" {
		t.Errorf("last element should be empty string, got %q", result[2])
	}
}

func TestSplitQuestions_NoNewline(t *testing.T) {
	result := SplitQuestions("single")
	if len(result) != 1 || result[0] != "single" {
		t.Errorf("got %v, want [single]", result)
	}
}

// =============================================================================
// SplitKeywords — Python: re.split(r"[,，;；、\r\n]+", ...)
// =============================================================================

func TestSplitKeywords_Comma(t *testing.T) {
	result := SplitKeywords("kw1,kw2,kw3")
	if len(result) != 3 {
		t.Fatalf("len = %d, want 3", len(result))
	}
}

func TestSplitKeywords_ChineseComma(t *testing.T) {
	result := SplitKeywords("kw1，kw2，kw3")
	if len(result) != 3 {
		t.Fatalf("len = %d, want 3", len(result))
	}
}

func TestSplitKeywords_MixedDelimiters(t *testing.T) {
	result := SplitKeywords("kw1,kw2；kw3")
	if len(result) != 3 {
		t.Fatalf("len = %d, want 3, got %v", len(result), result)
	}
}

func TestSplitKeywords_FiltersEmptyStrings(t *testing.T) {
	result := SplitKeywords("kw1,,kw2")
	// Python: re.split → ["kw1", "", "kw2"] → after filter: ["kw1", "kw2"]
	if len(result) != 2 {
		t.Errorf("empty strings should be filtered: got %v", result)
	}
}

func TestSplitKeywords_Empty(t *testing.T) {
	result := SplitKeywords("")
	// Python: re.split on "" → [""], then filtered by if k.strip()
	if len(result) != 0 {
		t.Errorf("got %v, want empty", result)
	}
}

// =============================================================================
// CreateChunkTime — Python: datetime.now().timestamp() has sub-second precision
// =============================================================================

func TestCreateChunkTime_Format(t *testing.T) {
	timeStr, ts := CreateChunkTime()
	if timeStr == "" {
		t.Error("create_time should not be empty")
	}
	if len(timeStr) != 19 {
		t.Errorf("expected 19 chars (2006-01-02 15:04:05), got %q", timeStr)
	}
	// Python: datetime.now().timestamp() returns float with fractional part
	frac := ts - math.Floor(ts)
	if frac <= 0 {
		t.Errorf("timestamp should have sub-second precision, got frac=%f", frac)
	}
}

// =============================================================================
// RenameTextToContentWithWeight — Python processChunks logic
// =============================================================================

func TestRenameTextToContentWithWeight_Basic(t *testing.T) {
	chunk := map[string]any{"text": "hello world"}
	RenameTextToContentWithWeight(chunk)
	if _, exists := chunk["text"]; exists {
		t.Error("text key should be removed")
	}
	if chunk["content_with_weight"] != "hello world" {
		t.Errorf("content_with_weight = %q, want \"hello world\"", chunk["content_with_weight"])
	}
}

func TestRenameTextToContentWithWeight_PreservesExisting(t *testing.T) {
	chunk := map[string]any{"content_with_weight": "already set", "text": "hello"}
	RenameTextToContentWithWeight(chunk)
	if chunk["content_with_weight"] != "already set" {
		t.Errorf("preserved value should not be overwritten")
	}
	if _, exists := chunk["text"]; exists {
		t.Error("text should still be removed")
	}
}

func TestRenameTextToContentWithWeight_NoTextKey(t *testing.T) {
	chunk := map[string]any{"other": "value"}
	RenameTextToContentWithWeight(chunk)
	if _, exists := chunk["content_with_weight"]; exists {
		t.Error("should not add content_with_weight when no text key")
	}
}
