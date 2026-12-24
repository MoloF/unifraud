package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/engine"
	"github.com/MoloF/unifraud/internal/store"
)

const (
	// shutdownTimeout is how long the answers of the HTTP server may take
	// after the loop has stopped. No request waits for the loop then.
	shutdownTimeout = 5 * time.Second
	// readHeaderTimeout keeps a client that sends nothing from holding a
	// connection.
	readHeaderTimeout = 10 * time.Second
)

// system is what the command run takes from the system. A test gives its own.
type system struct {
	// notify returns the signals to stop the process and to reload its
	// config, and what turns them off. They come apart: a full channel drops
	// a signal, and a reload that waits must not cost a stop. A write to a
	// standard output that nobody reads any more is an error from then on and no
	// end of the process.
	notify    func() (stops, reloads <-chan os.Signal, off func())
	openStore func(settings config.Storage, log *slog.Logger) (store.Store, error)
	listen    func(address string) (net.Listener, error)
}

func realSystem() system {
	return system{
		notify: func() (stops, reloads <-chan os.Signal, off func()) {
			stop, reload := make(chan os.Signal, 1), make(chan os.Signal, 1)
			signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
			signal.Notify(reload, syscall.SIGHUP)
			signal.Ignore(syscall.SIGPIPE)
			return stop, reload, func() {
				signal.Stop(stop)
				signal.Stop(reload)
				signal.Reset(syscall.SIGPIPE)
			}
		},
		openStore: openStore,
		listen:    func(address string) (net.Listener, error) { return net.Listen("tcp", address) },
	}
}

// openStore opens the storage the config chooses.
func openStore(settings config.Storage, log *slog.Logger) (store.Store, error) {
	if settings.InMemory {
		// The memory has no limit of a transaction, but without a budget a
		// batch of millions of events would wait in it as one chunk.
		return store.NewMemory(store.Budget{Bytes: int64(settings.MemtableMB) << 20 / 4}, time.Now), nil
	}
	return store.OpenBadger(store.BadgerOptions{
		Path:         settings.Path,
		MemtableMB:   settings.MemtableMB,
		BlockCacheMB: settings.BlockCacheMB,
		GCEvery:      settings.GCEvery,
		Log:          log,
	})
}

// runEngine starts the engine and works until a signal or a failure. The code
// is 0 after a signal, 1 when the config is right and the work did not go, and 2
// for a wrong call or config.
func runEngine(args []string, stdout io.Writer, stderr io.Writer, lookupEnv func(string) (string, bool), sys system) int {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	path := flags.String("c", "", "path to the config file")
	if code, stop := parseFlags(flags, args, runUsage, stdout, stderr); stop {
		return code
	}
	if *path == "" {
		fmt.Fprintf(stderr, "unifraud run: flag -c is required\n\n%s", runUsage)
		return exitUsage
	}
	cfg, warnings, err := config.Load(*path, lookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitUsage
	}
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	redirectStandardLog(log)
	logWarnings(log, warnings)

	// A signal that comes during the start waits for its end.
	stops, reloads, turnOff := sys.notify()
	defer turnOff()
	s := &server{log: log, stdout: stdout, reload: func(ctx context.Context, e *engine.Engine) error {
		cfg, warnings, err := config.Load(*path, lookupEnv)
		if err != nil {
			return err
		}
		logWarnings(log, warnings)
		return e.Reload(ctx, cfg)
	}}
	if err := s.run(cfg, stops, reloads, sys); err != nil {
		log.Error("the engine failed", slog.Any("error", err))
		return exitFailure
	}
	log.Info("the engine has stopped")
	return exitOK
}

func logWarnings(log *slog.Logger, warnings []string) {
	for _, warning := range warnings {
		log.Warn("the config has a flaw", slog.String("flaw", warning))
	}
}

// server is a running engine with its HTTP server.
type server struct {
	log *slog.Logger
	// stdout takes the messages of the outputs of the type stdout and nothing
	// else.
	stdout io.Writer
	// reload reads the config again and gives it to the engine.
	reload func(ctx context.Context, e *engine.Engine) error
}

// run returns nil after a signal to stop.
func (s *server) run(cfg *config.Config, stops, reloads <-chan os.Signal, sys system) (err error) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	storage, err := sys.openStore(cfg.Storage, s.log)
	if err != nil {
		return err
	}
	// The storage closes last: by then nobody works with it.
	defer func() { err = errors.Join(err, storage.Close()) }()

	e, err := engine.New(ctx, engine.Options{Config: cfg, Store: storage, Stdout: s.stdout, Log: s.log, Now: time.Now})
	if err != nil {
		return err
	}
	listener, err := sys.listen(cfg.Server.Listen)
	if err != nil {
		return fmt.Errorf("server.listen: %w", err)
	}
	// The key is in the config and the check of the token is not in this
	// build, so whoever has set a token must hear that it does not protect.
	s.log.Warn("the intake is open to everyone: this build does not check server.admin_token yet")

	routes := http.NewServeMux()
	routes.Handle("POST /api/v1/ingest/{topic}", e.Ingest())
	web := &http.Server{
		Handler:           routes,
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
	served := make(chan error, 1)
	go func() { served <- web.Serve(listener) }()
	worked := make(chan error, 1)
	go func() { worked <- e.Run(ctx) }()
	go s.reloadOn(ctx, reloads, e)
	s.log.Info("the engine has started", slog.String("listen", listener.Addr().String()), slog.String("version", version))

	err = s.wait(stop, stops, worked, served)

	// The loop has ended, and with it every request that waited for it.
	ending, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if web.Shutdown(ending) != nil {
		// Some client does not read its answer: its connection is cut.
		_ = web.Close()
	}
	return err
}

// wait returns when the loop has ended, and tells why it ended: nil after a
// signal to stop.
func (s *server) wait(stop func(), stops <-chan os.Signal, worked, served <-chan error) error {
	var failure error
	for {
		select {
		case signal := <-stops:
			s.log.Info("the engine stops", slog.String("signal", signal.String()))
			stop()
		case err := <-served:
			// Without the server the engine is deaf to HTTP: that is no
			// work.
			failure = fmt.Errorf("the HTTP server: %w", err)
			stop()
		case err := <-worked:
			return errors.Join(failure, err)
		}
	}
}

// reloadOn reloads the config on every signal, one at a time, until ctx is
// done. Of the signals that come during a reload one waits: it reads the file
// as it is by then.
func (s *server) reloadOn(ctx context.Context, reloads <-chan os.Signal, e *engine.Engine) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-reloads:
		}
		switch err := s.reload(ctx, e); {
		case err == nil:
			s.log.Info("the config is reloaded")
		case ctx.Err() != nil, errors.Is(err, store.ErrGet):
			// The process ends, and with a storage that has failed it is
			// the end of the process that tells why.
			return
		default:
			s.log.Warn("the config is not reloaded, the former one holds", slog.Any("error", err))
		}
	}
}
