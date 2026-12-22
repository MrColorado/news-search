// Package swagger serves the description of the search API and a page to try it.
package swagger

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

var (
	//go:embed openapi.yaml
	openAPISpec []byte
	//go:embed swagger.html
	swaggerPage []byte
)

// Setup registers /swagger and /openapi.yaml on the router.
func Setup(router *gin.Engine) {
	router.GET("/openapi.yaml", func(c *gin.Context) { c.Data(http.StatusOK, "application/yaml", openAPISpec) })
	router.GET("/swagger", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", swaggerPage) })
}
