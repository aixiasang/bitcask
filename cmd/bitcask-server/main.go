package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/aixiasang/bitcask"
	httpserver "github.com/aixiasang/bitcask/http/server"
)

func main() {
	var (
		dataDir   = flag.String("dir", "./bitcask-data", "data directory")
		httpAddr  = flag.String("http", ":8080", "HTTP server address")
		syncWrite = flag.Bool("sync", false, "sync on every write")
	)
	flag.Parse()

	// Create data directory
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("failed to create data directory: %v", err)
	}

	// Open database
	opts := bitcask.DefaultOptions
	opts.DirPath = *dataDir
	opts.SyncWrites = *syncWrite

	db, err := bitcask.Open(opts)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}

	// Create HTTP server
	server := httpserver.New(db, *httpAddr)

	// Handle graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("shutting down server...")
		server.Close()
		db.Close()
		os.Exit(0)
	}()

	// Start server
	log.Printf("Bitcask HTTP server started")
	log.Printf("  Data directory: %s", *dataDir)
	log.Printf("  HTTP address: %s", *httpAddr)
	log.Printf("  Sync writes: %v", *syncWrite)
	log.Println()
	log.Println("API endpoints:")
	log.Println("  GET    /health              - health check")
	log.Println("  GET    /api/v1/kv/{key}     - get value")
	log.Println("  PUT    /api/v1/kv/{key}     - set value")
	log.Println("  DELETE /api/v1/kv/{key}     - delete key")
	log.Println("  GET    /api/v1/keys         - list all keys")
	log.Println("  POST   /api/v1/batch        - batch operations")
	log.Println("  GET    /api/v1/stat         - statistics")
	log.Println("  POST   /api/v1/merge        - trigger merge")
	log.Println("  POST   /api/v1/redis/       - Redis commands")

	if err := server.Start(); err != nil {
		log.Fatalf("failed to start server: %v", err)
	}
}
