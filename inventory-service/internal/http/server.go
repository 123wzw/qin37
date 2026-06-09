package httpserver

import (
	"database/sql"
	"net/http"

	"github.com/gin-gonic/gin"

	"inventory-service/internal/db"
)

type HTTPHandler struct {
	db *sql.DB
}

func NewHTTPHandler(database *sql.DB) *HTTPHandler {
	return &HTTPHandler{db: database}
}

func (h *HTTPHandler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"service": "inventory-service",
	})
}

func (h *HTTPHandler) GetStock(c *gin.Context) {
	productID := c.Param("productId")
	stock, err := db.GetStock(h.db, productID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"success": false,
			"message": err.Error(),
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success":   true,
		"product_id": productID,
		"stock":     stock,
	})
}

func CreateHTTPServer(database *sql.DB) *gin.Engine {
	r := gin.Default()
	handler := NewHTTPHandler(database)

	r.GET("/health", handler.Health)
	r.GET("/stock/:productId", handler.GetStock)

	return r
}
