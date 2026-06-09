package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"

	_ "github.com/go-sql-driver/mysql"
)

type DBConfig struct {
	Host     string
	Port     string
	User     string
	Password string
	Name     string
}

func getDBConfig() DBConfig {
	return DBConfig{
		Host:     getEnv("DB_HOST", "localhost"),
		Port:     getEnv("DB_PORT", "3306"),
		User:     getEnv("DB_USER", "root"),
		Password: getEnv("DB_PASSWORD", "root"),
		Name:     getEnv("DB_NAME", "inventory_db"),
	}
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}

func InitDB() (*sql.DB, error) {
	cfg := getDBConfig()
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true",
		cfg.User, cfg.Password, cfg.Host, cfg.Port, cfg.Name)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}

	if err = db.Ping(); err != nil {
		return nil, err
	}

	if err = createTables(db); err != nil {
		return nil, err
	}

	log.Println("Inventory database initialized")
	return db, nil
}

func createTables(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS inventory (
			id BIGINT AUTO_INCREMENT PRIMARY KEY,
			product_id VARCHAR(64) NOT NULL UNIQUE,
			stock INT NOT NULL DEFAULT 0,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		)
	`)
	if err != nil {
		return err
	}

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS inventory_txn (
			id BIGINT AUTO_INCREMENT PRIMARY KEY,
			txn_id VARCHAR(64) NOT NULL UNIQUE,
			product_id VARCHAR(64) NOT NULL,
			quantity INT NOT NULL,
			txn_type VARCHAR(32) NOT NULL,
			status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			INDEX idx_txn_id (txn_id),
			INDEX idx_product_id (product_id)
		)
	`)
	return err
}

func DeductStock(db *sql.DB, txnID, productID string, quantity int) (int, error) {
	tx, err := db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var existingStatus string
	err = tx.QueryRow("SELECT status FROM inventory_txn WHERE txn_id = ? FOR UPDATE", txnID).Scan(&existingStatus)
	if err == nil {
		if existingStatus == "COMPLETED" {
			var remainingStock int
			err = tx.QueryRow("SELECT stock FROM inventory WHERE product_id = ?", productID).Scan(&remainingStock)
			if err != nil {
				return 0, err
			}
			if err = tx.Commit(); err != nil {
				return 0, err
			}
			return remainingStock, nil
		}
		return 0, fmt.Errorf("transaction exists with status: %s", existingStatus)
	}
	if err != sql.ErrNoRows {
		return 0, err
	}

	var currentStock int
	err = tx.QueryRow("SELECT stock FROM inventory WHERE product_id = ? FOR UPDATE", productID).Scan(&currentStock)
	if err == sql.ErrNoRows {
		return 0, fmt.Errorf("product not found")
	}
	if err != nil {
		return 0, err
	}

	if currentStock < quantity {
		return 0, fmt.Errorf("insufficient stock")
	}

	_, err = tx.Exec("UPDATE inventory SET stock = stock - ? WHERE product_id = ?", quantity, productID)
	if err != nil {
		return 0, err
	}

	_, err = tx.Exec(
		"INSERT INTO inventory_txn (txn_id, product_id, quantity, txn_type, status) VALUES (?, ?, ?, 'DEDUCT', 'COMPLETED')",
		txnID, productID, quantity,
	)
	if err != nil {
		return 0, err
	}

	if err = tx.Commit(); err != nil {
		return 0, err
	}

	return currentStock - quantity, nil
}

func RollbackStock(db *sql.DB, txnID, productID string, quantity int) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var txnProductID string
	var txnQuantity int
	var status string
	err = tx.QueryRow(
		"SELECT product_id, quantity, status FROM inventory_txn WHERE txn_id = ? FOR UPDATE",
		txnID,
	).Scan(&txnProductID, &txnQuantity, &status)
	if err == sql.ErrNoRows {
		return fmt.Errorf("transaction not found: %s", txnID)
	}
	if err != nil {
		return err
	}

	if status == "ROLLED_BACK" {
		return tx.Commit()
	}

	if status != "COMPLETED" {
		return fmt.Errorf("cannot rollback transaction with status: %s", status)
	}

	_, err = tx.Exec("UPDATE inventory SET stock = stock + ? WHERE product_id = ?", txnQuantity, txnProductID)
	if err != nil {
		return err
	}

	_, err = tx.Exec(
		"UPDATE inventory_txn SET status = 'ROLLED_BACK' WHERE txn_id = ?",
		txnID,
	)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func GetStock(db *sql.DB, productID string) (int, error) {
	var stock int
	err := db.QueryRow("SELECT stock FROM inventory WHERE product_id = ?", productID).Scan(&stock)
	if err == sql.ErrNoRows {
		return 0, fmt.Errorf("product not found")
	}
	return stock, err
}

func SeedInitialData(db *sql.DB) error {
	products := map[string]int{
		"prod_001": 100,
		"prod_002": 200,
		"prod_003": 50,
	}

	for productID, stock := range products {
		_, err := db.Exec(
			"INSERT IGNORE INTO inventory (product_id, stock) VALUES (?, ?)",
			productID, stock,
		)
		if err != nil {
			return err
		}
	}
	log.Println("Initial inventory data seeded")
	return nil
}
