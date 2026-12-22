// Command indexer writes the articles of the stream to its index and serves the search API.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/MrColorado/news-search/api"
	"github.com/MrColorado/news-search/api/admin"
	"github.com/MrColorado/news-search/api/swagger"
	"github.com/MrColorado/news-search/internal/logging"
	"github.com/MrColorado/news-search/repository"
	"github.com/MrColorado/news-search/service"
)

const (
	namespace = "indexer"

	shutdownTimeout = 5 * time.Second
	headerTimeout   = 5 * time.Second

	flagNATSURL   = "nats-url"
	flagIndexPath = "index-path"
	flagAPIAddr   = "api-addr"
	flagAdminAddr = "admin-addr"
	flagLogLevel  = "log-level"
)

type Config struct {
	NATSURL   string `mapstructure:"nats-url"`
	IndexPath string `mapstructure:"index-path"`
	APIAddr   string `mapstructure:"api-addr"`
	AdminAddr string `mapstructure:"admin-addr"`
	LogLevel  string `mapstructure:"log-level"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	settings, err := GetConfig()
	if err != nil {
		return err
	}
	logger, err := logging.New(settings.LogLevel)
	if err != nil {
		return err
	}
	defer func() { _ = logger.Sync() }() // fails on a terminal, with nothing left to do

	repository.InitMetrics(namespace)
	service.InitMetrics(namespace)

	index, err := repository.OpenBleve(settings.IndexPath)
	if err != nil {
		return err
	}
	defer func() {
		if err := index.Close(); err != nil {
			logger.Error("close index", zap.Error(err))
		}
	}()

	// Search has to start even when NATS is down.
	natsConn, err := nats.Connect(settings.NATSURL, nats.Name(namespace), nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true))
	if err != nil {
		return fmt.Errorf("connect to nats: %w", err)
	}
	defer natsConn.Close()
	js, err := jetstream.New(natsConn)
	if err != nil {
		return fmt.Errorf("open jetstream: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	indexer := service.NewIndexer(repository.NewNATS(js), index, logger)

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	api.SetupSearchController(router, service.NewSearch(index, time.Now), logger)
	swagger.Setup(router)

	apiServer := &http.Server{Addr: settings.APIAddr, ReadHeaderTimeout: headerTimeout, Handler: router}
	adminServer := &http.Server{
		Addr:              settings.AdminAddr,
		ReadHeaderTimeout: headerTimeout,
		Handler: admin.NewHandler(prometheus.DefaultGatherer, map[string]admin.Check{
			"index": index.Check,
			"nats": func(context.Context) error {
				if status := natsConn.Status(); status != nats.CONNECTED {
					return fmt.Errorf("connection is %s", status)
				}
				return nil
			},
		}),
	}
	servers := []*http.Server{apiServer, adminServer}

	var wg sync.WaitGroup
	serverErr := make(chan error, len(servers))
	for _, server := range servers {
		wg.Go(func() {
			if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				serverErr <- fmt.Errorf("server on %s: %w", server.Addr, err)
				stop()
			}
		})
	}
	wg.Go(func() { indexer.Run(ctx) })
	logger.Info("indexer started", zap.String("index", settings.IndexPath), zap.String("api", settings.APIAddr))

	<-ctx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancelShutdown()
	for _, server := range servers {
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("shut down server", zap.String("addr", server.Addr), zap.Error(err))
		}
	}
	wg.Wait()
	close(serverErr)
	logger.Info("indexer stopped")
	var failures []error
	for err := range serverErr {
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

// GetConfig reads each setting from its flag, then its environment variable, then its default.
func GetConfig() (Config, error) {
	pflag.String(flagNATSURL, "nats://127.0.0.1:4222", "NATS server URL")
	pflag.String(flagIndexPath, "data/index.bleve", "directory of the index")
	pflag.String(flagAPIAddr, ":8080", "search API address")
	pflag.String(flagAdminAddr, ":9090", "admin server address")
	pflag.String(flagLogLevel, "info", "log level to use: debug, info, warn, error")
	pflag.Parse()

	viper.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
	viper.AutomaticEnv()
	if err := viper.BindPFlags(pflag.CommandLine); err != nil {
		return Config{}, fmt.Errorf("bind flags: %w", err)
	}
	var settings Config
	if err := viper.Unmarshal(&settings); err != nil {
		return Config{}, fmt.Errorf("read configuration: %w", err)
	}
	return settings, nil
}
