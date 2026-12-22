// Command scheduler publishes a fetch job for every feed that is due.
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

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/rueidis"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/MrColorado/news-search/api/admin"
	"github.com/MrColorado/news-search/internal/config"
	"github.com/MrColorado/news-search/internal/logging"
	"github.com/MrColorado/news-search/repository"
	"github.com/MrColorado/news-search/service"
)

const (
	namespace = "scheduler"

	startupTimeout  = 10 * time.Second
	shutdownTimeout = 5 * time.Second
	headerTimeout   = 5 * time.Second

	flagNATSURL    = "nats-url"
	flagValkeyAddr = "valkey-addr"
	flagFeedsFile  = "feeds-file"
	flagAdminAddr  = "admin-addr"
	flagLogLevel   = "log-level"
)

type Config struct {
	NATSURL        string `mapstructure:"nats-url"`
	ValkeyAddr     string `mapstructure:"valkey-addr"`
	FeedsFile      string `mapstructure:"feeds-file"`
	AdminAddr      string `mapstructure:"admin-addr"`
	LogLevel       string `mapstructure:"log-level"`
	PartitionCount int    `mapstructure:"partition-count"`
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

	feeds, err := repository.LoadFeeds(settings.FeedsFile)
	if err != nil {
		return err
	}

	valkeyClient, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{settings.ValkeyAddr}, DisableCache: true})
	if err != nil {
		return fmt.Errorf("connect to valkey: %w", err)
	}
	defer valkeyClient.Close()

	// The default gives up after a minute and would leave the process running but useless.
	natsConn, err := nats.Connect(settings.NATSURL, nats.Name(namespace), nats.MaxReconnects(-1))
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

	natsRepository := repository.NewNATS(js)
	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := natsRepository.EnsureFetchStream(startupCtx); err != nil {
		return err
	}

	scheduler := service.NewScheduler(feeds, settings.PartitionCount, repository.NewValkey(valkeyClient), natsRepository, logger)
	server := &http.Server{
		Addr:              settings.AdminAddr,
		ReadHeaderTimeout: headerTimeout,
		Handler: admin.NewHandler(prometheus.DefaultGatherer, map[string]admin.Check{
			"valkey": func(ctx context.Context) error {
				return valkeyClient.Do(ctx, valkeyClient.B().Ping().Build()).Error()
			},
			"nats": func(context.Context) error {
				if status := natsConn.Status(); status != nats.CONNECTED {
					return fmt.Errorf("connection is %s", status)
				}
				return nil
			},
		}),
	}

	var wg sync.WaitGroup
	serverErr := make(chan error, 1)
	wg.Go(func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serverErr <- fmt.Errorf("admin server: %w", err)
			stop()
		}
		close(serverErr)
	})
	wg.Go(func() { scheduler.Run(ctx) })
	logger.Info("scheduler started", zap.Int("feeds", len(feeds)), zap.Int("partitions", settings.PartitionCount))

	<-ctx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("shut down admin server", zap.Error(err))
	}
	wg.Wait()
	logger.Info("scheduler stopped")
	return <-serverErr
}

// GetConfig reads each setting from its flag, then its environment variable, then its default.
func GetConfig() (Config, error) {
	pflag.String(flagNATSURL, "nats://127.0.0.1:4222", "NATS server URL")
	pflag.String(flagValkeyAddr, "127.0.0.1:6379", "Valkey address")
	pflag.String(flagFeedsFile, "feeds.yaml", "feed list")
	pflag.String(flagAdminAddr, ":9090", "admin server address")
	pflag.String(flagLogLevel, "info", "log level to use: debug, info, warn, error")
	config.AddPartitionCount(pflag.CommandLine)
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
	if err := config.CheckPartitionCount(settings.PartitionCount); err != nil {
		return Config{}, err
	}
	return settings, nil
}
