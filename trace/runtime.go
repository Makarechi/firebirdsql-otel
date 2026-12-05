// Package trace provides an experimental in-process Firebird Trace collector.
// It never starts a trace session from an SQL callback.
package trace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Makarechi/firebirdsql-otel/internal/traceparse"
	"github.com/nakagami/firebirdsql"
)

type Event = traceparse.Event
type Table = traceparse.Table

const shutdownDrainGrace = 250 * time.Millisecond

// Causes of an unexpected collector end, as reported by Runtime.Wait and
// SpanRuntime.Wait. Match them with errors.Is; the text is not part of the API.
// None of them carries connection details.
var (
	// ErrStreamEnded reports that Firebird stopped sending the Trace stream.
	ErrStreamEnded = errors.New("trace: stream ended unexpectedly")
	// ErrCollectorEnded reports that the span collector stopped without a cause
	// from the Trace stream.
	ErrCollectorEnded = errors.New("trace: collector ended unexpectedly")
	// ErrSessionCleanupTimeout reports that stopping the server session timed out.
	ErrSessionCleanupTimeout = errors.New("trace: session cleanup timed out")
	// ErrSessionCleanupFailed reports that the server session could not be stopped.
	ErrSessionCleanupFailed = errors.New("trace: session cleanup failed")
)

type Config struct {
	Address, User, Password, Database string
	// AuthPlugin selects the Services API authentication plugin. Empty uses
	// the driver's default (Srp256). Supported values are Srp256, Srp and Legacy_Auth.
	AuthPlugin string
	// WireCrypt controls Services API wire encryption. Nil keeps the driver's
	// default (enabled); set a pointer to false only for servers that require it.
	WireCrypt *bool
	// Name is an operator-chosen, non-sensitive session name, useful for diagnostics.
	Name   string
	Buffer int
}

type traceSession interface {
	WaitChunksContext(context.Context, chan string) error
	CloseContext(context.Context) error
}

type traceManager interface {
	StartWithNameContext(context.Context, string, string) (traceSession, error)
}

var newTraceManager = func(address, user, password string, options firebirdsql.ServiceManagerOptions) (traceManager, error) {
	return bufferedTraceManager{address: address, user: user, password: password, options: options}, nil
}

type Runtime struct {
	events       chan Event
	done         chan struct{}
	cancel       context.CancelFunc
	session      traceSession
	closeOnce    sync.Once
	closeDone    chan struct{}
	shutdown     chan struct{}
	shutdownOnce sync.Once
	discard      chan struct{}
	discardOnce  sync.Once

	mu       sync.Mutex
	err      error
	stopping bool
}

func Start(ctx context.Context, c Config) (*Runtime, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.Address == "" || c.User == "" || c.Database == "" || c.Name == "" {
		return nil, errors.New("trace: address, user, database and session name required")
	}
	if len(c.Address) > 512 || len(c.User) > 256 || len(c.Password) > 4096 || len(c.Database) > 1024 || len(c.Name) > 128 {
		return nil, errors.New("trace: configuration limits exceeded")
	}
	if !utf8.ValidString(c.Address) || !utf8.ValidString(c.User) || !utf8.ValidString(c.Password) || !utf8.ValidString(c.Database) || !utf8.ValidString(c.Name) {
		return nil, errors.New("trace: invalid configuration encoding")
	}
	if strings.ContainsAny(c.Name, "\r\n") {
		return nil, errors.New("trace: invalid session name")
	}
	if c.AuthPlugin != "" && c.AuthPlugin != "Srp256" && c.AuthPlugin != "Srp" && c.AuthPlugin != "Legacy_Auth" {
		return nil, errors.New("trace: invalid auth plugin")
	}
	filter, err := databaseFilter(c.Database)
	if err != nil {
		return nil, err
	}
	if c.Buffer == 0 {
		c.Buffer = 64
	}
	if c.Buffer < 1 || c.Buffer > 256 {
		return nil, errors.New("trace: invalid queue bound")
	}
	options := firebirdsql.GetDefaultServiceManagerOptions()
	if c.AuthPlugin != "" {
		options.AuthPlugin = c.AuthPlugin
	}
	if c.WireCrypt != nil {
		options.WireCrypt = *c.WireCrypt
	}
	manager, err := newTraceManager(c.Address, c.User, c.Password, options)
	if err != nil {
		return nil, errors.New("trace: manager creation failed")
	}
	session, err := manager.StartWithNameContext(ctx, c.Name, serverConfig(filter))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("trace: session start failed")
	}
	runCtx, cancel := context.WithCancel(context.Background())
	r := &Runtime{
		events:    make(chan Event, c.Buffer),
		done:      make(chan struct{}),
		cancel:    cancel,
		session:   session,
		closeDone: make(chan struct{}),
		shutdown:  make(chan struct{}),
		discard:   make(chan struct{}),
	}
	r.events <- Event{Source: "trace", Correlation: "unmatched", Kind: "lifecycle", Phase: "ready"}
	go r.run(runCtx)
	return r, nil
}

func serverConfig(filter string) string {
	return fmt.Sprintf(`database = %s {
 enabled = true
 log_statement_start = true
 log_statement_finish = true
 log_procedure_start = true
 log_procedure_finish = true
 log_function_start = true
 log_function_finish = true
 log_trigger_start = true
 log_trigger_finish = true
 print_plan = true
 explain_plan = true
 print_perf = true
 time_threshold = 0
 max_sql_length = %d
 max_arg_length = 1
 max_arg_count = 1
}
`, filter, traceparse.MaxSQL)
}

func (r *Runtime) run(ctx context.Context) {
	defer close(r.done)
	defer close(r.events)
	defer r.cancel()

	raw := make(chan string)
	finished := make(chan error, 1)
	go func() {
		finished <- r.session.WaitChunksContext(ctx, raw)
		close(raw)
	}()

	parser := traceparse.New()
	emit := func(events []Event) bool {
		for _, event := range events {
			select {
			case r.events <- event:
				continue
			default:
			}
			select {
			case r.events <- event:
			case <-r.discard:
				// Shutdown may need to unblock a full queue when there is no
				// consumer. Preserve the event whenever capacity is available.
				select {
				case r.events <- event:
				default:
				}
				continue
			case <-r.shutdown:
				timer := time.NewTimer(shutdownDrainGrace)
				select {
				case r.events <- event:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
				case <-timer.C:
					r.discardOnce.Do(func() { close(r.discard) })
					select {
					case r.events <- event:
					default:
					}
				case <-r.discard:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					select {
					case r.events <- event:
					default:
					}
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return false
				}
			case <-ctx.Done():
				return false
			}
		}
		return true
	}
	idle := time.NewTimer(250 * time.Millisecond)
	defer idle.Stop()
	for {
		select {
		case <-idle.C:
			if !emit(parser.FlushFinished()) {
				r.finish(nil)
				return
			}
			idle.Reset(250 * time.Millisecond)
		case chunk, ok := <-raw:
			if !ok {
				readErr := <-finished
				r.finish(readErr)
				emit(parser.Flush())
				return
			}
			if !emit(parser.Feed(chunk)) {
				r.finish(nil)
				return
			}
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			idle.Reset(250 * time.Millisecond)
		}
	}
}

func (r *Runtime) finish(readErr error) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r.requestClose(cleanupCtx)
	select {
	case <-r.closeDone:
	case <-cleanupCtx.Done():
		r.mu.Lock()
		r.err = errors.Join(r.err, ErrSessionCleanupTimeout)
		r.mu.Unlock()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.stopping {
		r.err = errors.Join(r.err, ErrStreamEnded)
	}
}

func (r *Runtime) requestClose(ctx context.Context) {
	r.closeOnce.Do(func() {
		go func() {
			if err := r.session.CloseContext(ctx); err != nil {
				r.mu.Lock()
				r.err = errors.Join(r.err, ErrSessionCleanupFailed)
				r.mu.Unlock()
			}
			close(r.closeDone)
		}()
	})
}

func (r *Runtime) Events() <-chan Event { return r.events }

// Shutdown stops the server-side Trace session, drains its final records and
// releases the service connection. The context bounds the entire cleanup.
func (r *Runtime) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	r.stopping = true
	r.mu.Unlock()
	r.shutdownOnce.Do(func() { close(r.shutdown) })
	r.requestClose(ctx)
	select {
	case <-r.done:
		r.mu.Lock()
		defer r.mu.Unlock()
		return errors.Join(r.err, ctx.Err())
	case <-ctx.Done():
		r.cancel()
		return ctx.Err()
	}
}

func (r *Runtime) Wait(ctx context.Context) error {
	select {
	case <-r.done:
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// databaseFilter escapes the SIMILAR TO expression, then its trace-config container.
// Firebird uses backslash for the regex escape and doubled braces in config values.
func databaseFilter(path string) (string, error) {
	if path == "" || len(path) > 1024 || !utf8.ValidString(path) {
		return "", errors.New("trace: invalid database path")
	}
	var pattern strings.Builder
	for _, r := range path {
		if unicode.IsControl(r) || r == '"' {
			return "", errors.New("trace: unsupported database path character")
		}
		if strings.ContainsRune(`[]()|^-+*%_?{}\`, r) {
			pattern.WriteByte('\\')
		}
		pattern.WriteRune(r)
	}
	encoded := strings.NewReplacer("{", "{{", "}", "}}").Replace(pattern.String())
	return `"` + encoded + `"`, nil
}
