package main

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestGracefulCancellationStatePreservation(t *testing.T) {
	dbFile := "test_checkpoints.db"
	defer os.Remove(dbFile)

	store, err := NewCheckpointStore(dbFile)
	if err != nil {
		t.Fatalf("Failed to create store: %v", err)
	}
	defer store.Close()

	engine := NewAgentEngine(store)
	ctx := context.Background()

	runID := "test-run-xyz"
	initialState := map[string]interface{}{"task": "summarize documents"}

	// Start agent simulation
	engine.StartRun(ctx, runID, "summarizer_node", initialState)

	// Let it tick and stream a couple of states
	time.Sleep(450 * time.Millisecond)

	// Issue cancellation request
	if err := engine.CancelRun(runID); err != nil {
		t.Fatalf("Failed to cancel run: %v", err)
	}

	// Allow cancellation goroutine to flush
	time.Sleep(100 * time.Millisecond)

	// Verify state was durably salvaged
	records, err := store.GetUnpersisted(runID)
	if err != nil {
		t.Fatalf("Failed to query store: %v", err)
	}

	// Since cancel triggers a persisted flush, unpersisted items should be empty 
	// because they were explicitly committed/marked as persisted during the cleanup handler.
	if len(records) != 0 {
		t.Errorf("Expected 0 unpersisted records after flush, got %d", len(records))
	}

	// Direct check on database query for the run items confirming existence
	query := `SELECT count(*) FROM checkpoints WHERE run_id = ? AND is_persisted = 1`
	var count int
	if err := store.db.QueryRow(query, runID).Scan(&count); err != nil {
		t.Fatalf("Failed to query database directly: %v", err)
	}

	if count == 0 {
		t.Errorf("Expected at least 1 persisted checkpoint entry salvaged upon cancellation, found 0")
	}
}
