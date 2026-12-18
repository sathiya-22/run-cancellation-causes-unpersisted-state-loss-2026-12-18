package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

type AgentEngine struct {
	store  *CheckpointStore
	mu     sync.Mutex
	active map[string]*RunContext
}

type RunContext struct {
	RunID       string
	CancelFunc  context.CancelFunc
	CurrentNode string
	Sequence    int
	StateData   map[string]interface{}
}

func NewAgentEngine(store *CheckpointStore) *AgentEngine {
	return &AgentEngine{
		store:  store,
		active: make(map[string]*RunContext),
	}
}

func (e *AgentEngine) StartRun(ctx context.Context, runID string, initialNode string, state map[string]interface{}) {
	runCtx, cancel := context.WithCancel(ctx)
	rc := &RunContext{
		RunID:      runID,
		CancelFunc: cancel,
		CurrentNode: initialNode,
		Sequence:   0,
		StateData:  state,
	}

	e.mu.Lock()
	e.active[runID] = rc
	e.mu.Unlock()

	// Simulate streaming execution graph loop
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-runCtx.Done():
				log.Printf("[Engine] Run %s intercepted cancellation signal. Flushing unpersisted state buffer...", runID)
				e.FlushAndPersist(rc)
				return
			case <-ticker.C:
				e.mu.Lock()
				rc.Sequence++
				rc.StateData["last_tick"] = time.Now().Format(time.RFC3339Nano)
				
				// Write to WAL checkpoint store as 'unpersisted' in-flight state
				record := CheckpointRecord{
					RunID:       rc.RunID,
					GraphNode:   rc.CurrentNode,
					SequenceNum: rc.Sequence,
					Payload:     StructToJsonString(rc.StateData),
					CapturedAt:  time.Now(),
					IsPersisted: false,
				}
				e.mu.Unlock()

				if err := e.store.UpsertPending(record); err != nil {
					log.Printf("[Engine Error] Failed to write in-flight state for %s: %v", runID, err)
				} else {
					log.Printf("[Engine] Streamed checkpoint saved (Run: %s, Seq: %d)", runID, rc.Sequence)
				}
			}
		}
	}()
}

func (e *AgentEngine) CancelRun(runID string) error {
	e.mu.Lock()
	rc, exists := e.active[runID]
	e.mu.Unlock()

	if !exists {
		return fmt.Errorf("run %s not found or already completed", runID)
	}

	// Trigger cancellation context
	rc.CancelFunc()
	return nil
}

func (e *AgentEngine) FlushAndPersist(rc *RunContext) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Perform emergency durability sync
	record := CheckpointRecord{
		RunID:       rc.RunID,
		GraphNode:   rc.CurrentNode,
		SequenceNum: rc.Sequence,
		Payload:     StructToJsonString(rc.StateData),
		CapturedAt:  time.Now(),
		IsPersisted: true, // Marked as safe durability commit on cancellation
	}

	if err := e.store.UpsertPending(record); err != nil {
		log.Printf("[CRITICAL] Failed to flush final state during cancellation for run %s: %v", rc.RunID, err)
	} else {
		log.Printf("[Engine] Successfully salvaged and durably persisted state for cancelled run %s at sequence %d", rc.RunID, rc.Sequence)
	}

	delete(e.active, rc.RunID)
}
