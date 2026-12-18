package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	dbPath := "runsafe_checkpoints.db"
	store, err := NewCheckpointStore(dbPath)
	if err != nil {
		log.Fatalf("Failed to initialize checkpoint store: %v", err)
	}
	defer store.Close()

	engine := NewAgentEngine(store)
	srv := NewServer(engine, store)

	server := &http.Server{
		Addr:    ":8080",
		Handler: srv.RegisterRoutes(),
	}

	// Graceful system signal shutdown coordination
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		log.Printf("Received system signal %v. Shutting down RunSafe Daemon gracefully...", sig)
		server.Shutdown(contextBackgroundDummy())
	}()

	log.Println("RunSafe Checkpoint Daemon active on port :8080. Zero API keys required.")
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("HTTP server error: %v", err)
	}
}

func contextBackgroundDummy() context.Context {
	return context.Background()
}
