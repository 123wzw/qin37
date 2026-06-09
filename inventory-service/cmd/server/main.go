package main

import (
	"log"
	"os"

	"inventory-service/internal/db"
	grpcserver "inventory-service/internal/grpc"
	httpserver "inventory-service/internal/http"
)

func main() {
	database, err := db.InitDB()
	if err != nil {
		log.Fatalf("Failed to initialize database: %v", err)
	}
	defer database.Close()

	if err := db.SeedInitialData(database); err != nil {
		log.Printf("Warning: Failed to seed initial data: %v", err)
	}

	httpPort := getEnv("HTTP_PORT", "8081")
	grpcPort := getEnv("GRPC_PORT", "50052")

	_, err = grpcserver.StartGRPCServer(grpcPort, database)
	if err != nil {
		log.Fatalf("Failed to start gRPC server: %v", err)
	}

	r := httpserver.CreateHTTPServer(database)
	go func() {
		log.Printf("Inventory HTTP server running on port %s", httpPort)
		if err := r.Run(":" + httpPort); err != nil {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	select {}
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}
