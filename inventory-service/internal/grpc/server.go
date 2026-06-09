package grpcserver

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "inventory-service/internal/proto"
	"inventory-service/internal/db"
)

type InventoryServer struct {
	pb.UnimplementedInventoryServiceServer
	db *sql.DB
}

func NewInventoryServer(db *sql.DB) *InventoryServer {
	return &InventoryServer{db: db}
}

func (s *InventoryServer) DeductStock(ctx context.Context, req *pb.DeductStockRequest) (*pb.DeductStockResponse, error) {
	remaining, err := db.DeductStock(s.db, req.TxnId, req.ProductId, int(req.Quantity))
	if err != nil {
		return &pb.DeductStockResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}
	return &pb.DeductStockResponse{
		Success:         true,
		Message:         "Stock deducted successfully",
		RemainingStock:  int32(remaining),
	}, nil
}

func (s *InventoryServer) RollbackStock(ctx context.Context, req *pb.RollbackStockRequest) (*pb.RollbackStockResponse, error) {
	err := db.RollbackStock(s.db, req.TxnId, req.ProductId, int(req.Quantity))
	if err != nil {
		return &pb.RollbackStockResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}
	return &pb.RollbackStockResponse{
		Success: true,
		Message: "Stock rolled back successfully",
	}, nil
}

func (s *InventoryServer) GetStock(ctx context.Context, req *pb.GetStockRequest) (*pb.GetStockResponse, error) {
	stock, err := db.GetStock(s.db, req.ProductId)
	if err != nil {
		return &pb.GetStockResponse{
			Success: false,
		}, nil
	}
	return &pb.GetStockResponse{
		Success:   true,
		ProductId: req.ProductId,
		Stock:     int32(stock),
	}, nil
}

func StartGRPCServer(port string, database *sql.DB) (*grpc.Server, error) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", port))
	if err != nil {
		return nil, fmt.Errorf("failed to listen: %v", err)
	}

	server := grpc.NewServer()
	pb.RegisterInventoryServiceServer(server, NewInventoryServer(database))
	reflection.Register(server)

	go func() {
		log.Printf("Inventory gRPC server running on port %s", port)
		if err := server.Serve(lis); err != nil {
			log.Fatalf("gRPC server failed: %v", err)
		}
	}()

	return server, nil
}
