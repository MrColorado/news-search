package swagger_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/MrColorado/news-search/api/swagger"
)

func TestSwagger(t *testing.T) {
	router := gin.New()
	swagger.Setup(router)
	get := func(target string) string {
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil))
		require.Equal(t, http.StatusOK, recorder.Code, target)
		return recorder.Body.String()
	}

	assert.Contains(t, get("/swagger"), `url: "/openapi.yaml"`)

	var spec struct {
		Paths map[string]struct {
			Get struct {
				Parameters []struct {
					Name string `yaml:"name"`
				} `yaml:"parameters"`
			} `yaml:"get"`
		} `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(get("/openapi.yaml")), &spec))
	var names []string
	for _, parameter := range spec.Paths["/search"].Get.Parameters {
		names = append(names, parameter.Name)
	}
	assert.Equal(t, []string{"q", "lang", "limit"}, names)
}
