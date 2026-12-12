package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"

	"alertengine/app/alerts"
	"alertengine/app/daily"
	"alertengine/app/news"
	"alertengine/app/rules"
	"alertengine/app/stream"
	"alertengine/app/symbols"
	"alertengine/app/twelvedata"
	"alertengine/app/ui"
	"alertengine/platform/httpx"
	"alertengine/platform/sqlite"
)

type serveConfig struct {
	addr      string
	dbPath    string
	apiKey    string
	credits   int
	shards    int
	logLevel  string
	pprofAddr string
	maxLive   int
	userCreds int
	newsCreds int
}

func newServeCommand() *cobra.Command {
	credits, _ := strconv.Atoi(env("TWELVEDATA_CREDITS_PER_MINUTE", "610"))
	cfg := serveConfig{}
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API, the live stream and the daily engine",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return serve(cmd.Context(), cfg)
		},
	}
	f := cmd.Flags()
	f.StringVar(&cfg.addr, "addr", env("ADDR", ":"+env("PORT", "8080")), "HTTP listen address (env ADDR or PORT)")
	f.StringVar(&cfg.dbPath, "db", env("DB_PATH", "data/alerts.db"), "SQLite database file (env DB_PATH)")
	f.StringVar(&cfg.apiKey, "api-key", env("TWELVEDATA_API_KEY", ""), "Twelve Data API key (env TWELVEDATA_API_KEY)")
	f.IntVar(&cfg.credits, "credits", credits, "Twelve Data credits per minute (env TWELVEDATA_CREDITS_PER_MINUTE)")
	f.IntVar(&cfg.shards, "shards", 0, "stream shards (0 = one per CPU)")
	userCreds, _ := strconv.Atoi(env("TWELVEDATA_USER_CREDITS", "100"))
	f.IntVar(&cfg.userCreds, "user-credits", userCreds, "credits per minute kept for user requests such as backtests; background refresh and warm-up use the rest (env TWELVEDATA_USER_CREDITS)")
	newsCreds, _ := strconv.Atoi(env("NEWS_CREDITS_PER_MINUTE", "60"))
	f.IntVar(&cfg.newsCreds, "news-credits", newsCreds, "credits per minute news rules may spend polling press releases; with more symbols each is polled less often (env NEWS_CREDITS_PER_MINUTE)")
	maxLive, _ := strconv.Atoi(env("STREAM_MAX_SYMBOLS", "500"))
	f.IntVar(&cfg.maxLive, "max-live-symbols", maxLive, "WebSocket symbol limit of the API key; symbols with the most rules win (env STREAM_MAX_SYMBOLS, negative = no cap)")
	f.StringVar(&cfg.pprofAddr, "pprof-addr", env("PPROF_ADDR", ""), "serve net/http/pprof on this address, e.g. 127.0.0.1:6060 (off when empty)")
	f.StringVar(&cfg.logLevel, "log-level", env("LOG_LEVEL", "info"), "debug, info, warn or error (env LOG_LEVEL)")
	return cmd
}

func serve(parent context.Context, cfg serveConfig) error {
	logger := newLogger(cfg.logLevel)
	slog.SetDefault(logger)
	if cfg.apiKey == "" {
		logger.Warn("TWELVEDATA_API_KEY is not set: live stream, warm-up and daily data are off; /eval/ticks still works")
	}

	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stop()
	if cfg.pprofAddr != "" {
		go servePprof(cfg.pprofAddr, logger)
	}

	if err := os.MkdirAll(filepath.Dir(cfg.dbPath), 0o755); err != nil {
		return fmt.Errorf("create database directory: %w", err)
	}
	db, err := sqlite.Open(cfg.dbPath)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer func() { _ = db.Close() }()

	// The alert writer gets its own context so it can flush after the HTTP
	// server and engines have stopped.
	writerCtx, stopWriter := context.WithCancel(context.Background())
	alertRepo := alerts.NewRepository(db)
	var writerDone sync.WaitGroup
	writerDone.Add(1)
	go func() {
		defer writerDone.Done()
		alertRepo.Start(writerCtx)
	}()
	defer func() {
		stopWriter()
		writerDone.Wait()
	}()

	market := twelvedata.NewClient(cfg.apiKey, "", cfg.credits, logger.With("component", "twelvedata"))
	market.ReserveForRequests(cfg.userCreds)
	streamCfg := stream.Config{Shards: cfg.shards, MaxLiveSymbols: cfg.maxLive, Alerts: alertRepo, Logger: logger.With("component", "stream"), Now: time.Now}
	if cfg.apiKey != "" {
		streamCfg.Warmup = market
	}
	streamSvc := stream.NewService(streamCfg)
	dailySvc := daily.NewService(daily.Config{Data: market, Alerts: alertRepo, Logger: logger.With("component", "daily"), Now: time.Now})
	newsSvc := news.NewService(news.Config{Feed: market, Alerts: alertRepo, Logger: logger.With("component", "news"), Now: time.Now, CreditsPerMinute: cfg.newsCreds})
	// The engines' own fetches (warm-up, daily refresh) are background work;
	// backtests run on the request's context and get the reserved credits.
	if err := streamSvc.Start(twelvedata.Background(ctx)); err != nil {
		return fmt.Errorf("start stream engine: %w", err)
	}
	if err := dailySvc.Start(twelvedata.Background(ctx)); err != nil {
		return fmt.Errorf("start daily engine: %w", err)
	}
	if cfg.apiKey != "" {
		if err := newsSvc.Start(twelvedata.Background(ctx)); err != nil {
			return fmt.Errorf("start news engine: %w", err)
		}
	}

	rulesRepo := rules.NewRepository(db)
	rulesSvc := rules.NewService(rulesRepo, logger.With("component", "rules"), streamSvc, dailySvc, newsSvc)
	if err := rulesSvc.Load(ctx); err != nil {
		return fmt.Errorf("load rules: %w", err)
	}

	var feed *twelvedata.Stream
	if cfg.apiKey != "" {
		feed = twelvedata.NewStream(cfg.apiKey, "", func(t twelvedata.Tick) { streamSvc.Push(stream.Tick(t)) }, logger.With("component", "websocket"))
		go func() {
			if err := stream.RunWorker(ctx, streamSvc, feed); err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("stream worker stopped", "err", err)
			}
		}()
		// Symbols over the WebSocket cap, or refused by it, get REST prices.
		go stream.RunPoller(twelvedata.Background(ctx), streamSvc, market, feed.Refused, stream.PollEvery)
	}

	router := newRouter(logger, health(feed, market, streamSvc),
		rules.NewController(rulesSvc),
		alerts.NewController(alertRepo),
		stream.NewController(streamSvc),
		daily.NewController(dailySvc, rulesSvc),
		symbols.NewController(market),
	)
	server := &http.Server{Addr: cfg.addr, Handler: router, ReadHeaderTimeout: 10 * time.Second}
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	logger.Info("listening", "addr", cfg.addr)

	select {
	case <-ctx.Done():
	case err := <-serverErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

type registrar interface{ Register(r gin.IRouter) }

// newRouter builds the gin engine with an explicit middleware chain.
func newRouter(logger *slog.Logger, healthHandler gin.HandlerFunc, controllers ...registrar) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(recoverJSON(logger), requestLog(logger))
	r.GET("/healthz", healthHandler)
	for _, c := range controllers {
		c.Register(r)
	}
	ui.Register(r)
	r.NoRoute(func(c *gin.Context) {
		httpx.Error(c, http.StatusNotFound, fmt.Sprintf("no route for %s %s; the API is described at /openapi.json", c.Request.Method, c.Request.URL.Path))
	})
	return r
}

func health(feed *twelvedata.Stream, market *twelvedata.Client, streamSvc *stream.Service) gin.HandlerFunc {
	return func(c *gin.Context) {
		out := gin.H{"status": "ok", "twelvedata": market.Stats(), "goroutines": runtime.NumGoroutine()}
		if polled := streamSvc.OverflowSymbols(); len(polled) > 0 {
			out["stream_polled_symbols"] = len(polled) // over the WebSocket cap: REST every 10 s
		}
		if feed != nil {
			connected, last := feed.Status()
			out["stream_connected"] = connected
			if refused := feed.Refused(); len(refused) > 0 {
				out["stream_refused_symbols"] = len(refused)
			}
			if !last.IsZero() {
				out["last_tick"] = last.UTC()
			}
		}
		c.JSON(http.StatusOK, out)
	}
}

// servePprof exposes profiling on a separate listener (keep it on localhost).
func servePprof(addr string, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	logger.Info("pprof listening", "addr", addr)
	if err := server.ListenAndServe(); err != nil {
		logger.Error("pprof server stopped", "err", err)
	}
}

func recoverJSON(logger *slog.Logger) gin.HandlerFunc {
	return gin.CustomRecovery(func(c *gin.Context, err any) {
		logger.Error("panic in handler", "path", c.Request.URL.Path, "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
	})
}

// requestLog logs failed requests at Info and the rest at Debug, so load
// tests don't flood the log.
func requestLog(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		level := slog.LevelDebug
		if c.Writer.Status() >= 400 {
			level = slog.LevelInfo
		}
		logger.Log(c.Request.Context(), level, "http",
			"method", c.Request.Method, "path", c.Request.URL.Path,
			"status", c.Writer.Status(), "ms", time.Since(start).Milliseconds())
	}
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l}))
}
