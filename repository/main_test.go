package repository_test

import (
	"os"
	"testing"

	"github.com/MrColorado/news-search/repository"
)

func TestMain(m *testing.M) {
	repository.InitMetrics("test")
	os.Exit(m.Run())
}
