package cmd

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/lesomnus/otx/log"
	"github.com/protobuf-orm/ent/dialect"
	entsql "github.com/protobuf-orm/ent/dialect/sql"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/lesomnus/payday/access"
	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/config"
	"github.com/lesomnus/payday/gate"
	"github.com/lesomnus/payday/grpcx"
	"github.com/lesomnus/payday/resource"
	"github.com/lesomnus/payday/trail"
	"github.com/lesomnus/payday/watch"
	"github.com/lesomnus/payday/web"

	app "github.com/lesomnus/ward"
	"github.com/lesomnus/ward/engine"
	"github.com/lesomnus/ward/internal/ent"
	"github.com/lesomnus/ward/layer"
	"github.com/lesomnus/ward/server/bare"
	"github.com/lesomnus/ward/server/pd"
)

// Server is Ward built: the database it runs on, the stack a caller reaches,
// and the server the evaluation loop writes through.
type Server struct {
	Db      *sql.DB
	Ent     *ent.Client
	Drv     dialect.Driver
	Dialect string
	Watch   *watch.Watch

	// Walled is what a caller reaches: Gate, Audit, Seal, Ops, then the sink.
	Walled app.Server

	// Ungated is what works out who is calling. It has no wall and no gate, so
	// it is never handed to anything a caller can reach.
	Ungated app.Server

	// Sink is what the evaluation loop writes through: under every layer of
	// Ward's, so the Seal does not refuse it. The loop's writes are kept off the
	// trail by the mark it puts on its context (engine.UnlessMarked).
	Sink app.Server

	// Auth reads a credential when a caller sends one. Ward asks for none: every
	// method is public (Everyone), so a call without one is served.
	Auth   auth.Handler
	Policy gate.Policy

	Access *access.Writer
	Spin   []any

	// Backend is what layer.Ops answers Ward's own RPCs with: the evaluation
	// loop, once serve has built it.
	Backend *layer.Backend

	// Register adds the services that are not payday's: the ones that read the
	// evaluation loop's state (package api).
	Register []func(*grpc.Server)
}

// Build opens the database and stacks the servers.
func Build(ctx context.Context, c Config) (*Server, error) {
	db, dialect, err := c.Db.Open(ctx)
	if err != nil {
		return nil, err
	}

	drv := entsql.OpenDB(dialect, db)
	client := ent.NewClient(ent.Driver(drv))

	b, err := c.Watch.Build(ctx, c.Db)
	if err != nil {
		db.Close()
		return nil, err
	}
	w := watch.New(b)
	ready := false
	defer func() {
		if !ready {
			_ = w.Close()
		}
	}()

	content, err := c.Audit.Contents()
	if err != nil {
		db.Close()
		return nil, err
	}

	// The trail records every write a caller made, inside its transaction. The
	// evaluation loop's own writes are taken out of it (engine.UnlessMarked).
	rec := bare.Recorders{
		engine.UnlessMarked{Recorder: pd.Recorder(content)},
		pd.ResourceRecorder(w, c.Watch.Outbox, nil, resource.RecorderOptions{}),
		pd.AccessRecorder(),
	}
	opts := []bare.Option{bare.WithMinter(pd.Minter()), bare.WithRecorder(rec)}

	sink, err := pd.NewSink(client, opts...)
	if err != nil {
		db.Close()
		return nil, err
	}
	walled, err := pd.NewSink(client, append(opts, bare.WithScope(pd.Wall()))...)
	if err != nil {
		db.Close()
		return nil, err
	}

	// The last builder handles a call first: Gate, Audit, Seal, Ops, then the sink.
	backend := &layer.Backend{}
	stacked, err := app.Build(walled.WithWatch(w), layer.OpsBuild(backend), layer.SealBuild(), pd.AuditBuild(), pd.GateBuild())
	if err != nil {
		db.Close()
		return nil, err
	}
	ungated, err := app.Build(sink.WithWatch(w), pd.AuditBuild())
	if err != nil {
		db.Close()
		return nil, err
	}

	s := &Server{
		Db: db, Ent: client, Drv: drv, Dialect: dialect, Watch: w,
		Walled: stacked, Ungated: ungated, Sink: sink.WithWatch(w),
		Backend: backend,
	}

	s.Access = &access.Writer{Sink: pd.AccessSink(client)}
	s.Spin = append(s.Spin, s.Access)
	if c.Watch.Outbox && b != nil {
		s.Spin = append(s.Spin, pd.Drain(client, b, c.Watch.Every()))
	}

	p, err := c.Audit.Policy()
	if err != nil {
		db.Close()
		return nil, err
	}
	if c.Spin.Lease != "" && c.Spin.Lease != config.LeaseNone {
		if p.Lease, err = c.Spin.Build(ctx, c.Db); err != nil {
			db.Close()
			return nil, err
		}
	}
	if p.On() {
		log.From(ctx).InfoContext(ctx, "trail: retention", "policy", p.String())
		s.Spin = append(s.Spin, trail.Sweep(pd.TrailStore(client), p))
	}

	ready = true
	return s, nil
}

func (s *Server) Close() error { return errors.Join(s.Watch.Close(), s.Db.Close()) }

// CloseWithin is [Server.Close] for a process on its way out: for [CloseGrace]
// at most, after which what has not been given back is the process's exit to
// take.
func (s *Server) CloseWithin(ctx context.Context) {
	done := make(chan error, 1)
	go func() { done <- s.Close() }()

	// The stop has ended `ctx`, and what is said here is said all the same.
	after := context.WithoutCancel(ctx)
	select {
	case err := <-done:
		if err != nil {
			log.From(after).WarnContext(after, "stopping: what the server was built on was not all given back", slog.Any("err", err))
		}
	case <-time.After(CloseGrace):
		log.From(after).WarnContext(after, "stopping: what the server was built on is not given back yet, and is not waited for", slog.Duration("within", CloseGrace))
	}
}

// Everyone serves every method without asking who is calling. Ward has no
// authentication yet; payday's default, auth.PublicDefault, answers only health
// and reflection and refuses everything else as Unauthenticated.
func Everyone(string) bool { return true }

// Grpc builds the server every call arrives at. Only Ward's own services are
// registered: payday's entities (tenant, holder, trail, outbox and the rest)
// are in the database and are not served.
func (s *Server) Grpc(ctx context.Context, c Config, opts ...grpc.ServerOption) (*grpc.Server, error) {
	h := s.Auth
	if h == nil {
		h = auth.Plain()
	}

	chain := grpcx.Serving(ctx, grpcx.WithDeadline(c.Server.CallTimeout())).
		WithUnary(auth.InterceptorUnary(pd.App, h, Resolver(s.Ungated), Everyone)).
		WithStream(auth.InterceptorStream(pd.App, h, Resolver(s.Ungated), Everyone)).
		WithUnary(grpcx.LimitUnary(c.Server.Limiter(), gate.ByTenant(), pd.Cost)).
		With(s.accessed().Interceptor()).
		With(gate.Interceptor(s.Policy)).
		With(s.Watch.Interceptor()).
		WithUnary(grpcx.ClosedUnary(c.Server.Closed()))

	os := append(opts, chain.ServerOptions()...)
	vs, err := c.Server.GrpcOptions()
	if err != nil {
		return nil, err
	}
	os = append(os, vs...)

	g := grpc.NewServer(os...)
	app.RegisterIssueServiceServer(g, s.Walled.Issue())
	app.RegisterIssueEventServiceServer(g, s.Walled.IssueEvent())
	for _, r := range s.Register {
		r(g)
	}

	return g, nil
}

func (s *Server) accessed() access.Config {
	return access.Config{
		Subjects: pd.Subjects,
		Refs:     pd.SubjectRefs,
		Address:  access.Peer,
		Writer:   s.Access,
	}
}

// Front is what a caller reaches Ward through: the gRPC server, and the mux a
// browser reaches the same server on.
type Front struct {
	Grpc *grpc.Server

	// Web is payday's second listener -- Connect and gRPC-Web translated into
	// Grpc -- and nil when the configuration names no http address. A program
	// that embeds Ward adds its own routes to it, a page for one, before or
	// after Serve starts: a ServeMux resolves a route when a request arrives.
	// Ward adds none; what is served beside the API is the embedder's.
	Web *web.Mux

	// What Web is served with, from the same server.tls as Grpc; nil is plain
	// text.
	tls *tls.Config

	// Tells Grpc to refuse a new call: a stop has begun.
	refuse context.CancelFunc
}

// Front builds what Serve answers on.
func (s *Server) Front(ctx context.Context, c Config) (*Front, error) {
	// Ended by Serve as it stops, and not by ctx, which a program that embeds
	// Ward may end once Ward has started.
	serving, refuse := context.WithCancel(context.WithoutCancel(ctx))
	f := &Front{refuse: refuse}

	var err error
	f.Grpc, err = s.Grpc(ctx, c,
		// No new call once a stop has begun, on a connection that was open.
		grpc.InTapHandle(refuseOnceStopped(serving)),
		// A connection that has said nothing yet is waited for by both of
		// gRPC's stops, two minutes unless told otherwise.
		grpc.ConnectionTimeout(ShutdownGrace),
	)
	if err != nil {
		refuse()
		return nil, err
	}

	if c.Http.Serves() {
		// A certificate that cannot be read fails the start, and the browser's
		// port asks for the client certificate the gRPC one asks for.
		f.tls, err = c.Server.Tls.Server()
		if err != nil {
			refuse()
			return nil, err
		}

		// Ward's http block stands beside `server` rather than in it.
		sc := c.Server
		sc.Http = c.Http
		f.Web, err = web.New(sc, f.Grpc)
		if err != nil {
			refuse()
			return nil, err
		}
	}

	return f, nil
}

// ShutdownGrace is how long a stop waits, from the moment the server is told
// to, for the calls it is already answering.
//
// There has to be one because a stream never ends on its own: a `Follow` runs
// until its client hangs up, so a server that waited for every call would wait
// on one open page until whoever stopped it killed it, and what it had left to
// do on its way out would not be done.
//
// Five seconds, and a constant rather than a setting, because the number that
// decides it is somebody else's: `docker stop` waits ten and kills, and
// Kubernetes thirty. A longer one is a grace nothing lives to use.
//
// It is the first of five parts, and `docker stop`'s ten are for all of them:
// the four here, and the telemetry's last batch after them (`TelemetryGrace` in
// `cli`). They come to nine and a half. A process that is killed part way does
// not get to say what it lost, so raising one is taking it from another.
const (
	ShutdownGrace = 5 * time.Second

	// CutGrace is how long what was cut has to end. Whatever looks at its
	// context has at once, and puts what a stream last read on the access
	// record as it goes; what does not is not waited for any longer than this.
	CutGrace = time.Second

	// LastWrite is how long the access record's last write may take, which is
	// a statement or two where the database answers, and all of it where the
	// database does not.
	LastWrite = 2 * time.Second

	// ShutdownLimit is the longest [Server.Serve] takes to return once it is
	// told to stop, with everything open that can be and a database that
	// answers nothing. The loops, which are told at the same moment, have as
	// long ([Beside]).
	ShutdownLimit = ShutdownGrace + CutGrace + LastWrite

	// CloseGrace is how long giving back what the server was built on may take
	// ([Server.CloseWithin]): the broker's connections and the pool's. Where
	// the other end answers it is a few round trips; where it does not, the
	// broker alone waits five seconds to say goodbye, and by then there is
	// nothing left to write.
	CloseGrace = 500 * time.Millisecond
)

// Serve answers on l with f.Grpc and, when h is not nil, on h with f.Web,
// until ctx is done or one of them fails. It lets what it is answering end
// before it returns, for [ShutdownGrace] and no longer: a Follow somebody
// holds open never ends on its own. It has returned within [ShutdownLimit] of
// being told to stop, whatever is open.
func (s *Server) Serve(ctx context.Context, f *Front, l net.Listener, h net.Listener) error {
	// Ended by the stop that was asked for, or below by a listener that failed:
	// both stop the same way.
	serving, end := context.WithCancel(ctx)
	defer end()

	// What is done once a stop has begun is done under a context the stop did
	// not end, what is logged too.
	after := context.WithoutCancel(ctx)

	var hs *http.Server
	if h != nil {
		hs = &http.Server{Handler: f.Web, TLSConfig: f.tls, ReadHeaderTimeout: 10 * time.Second}
	}

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-serving.Done()
		f.refuse()
		log.From(after).InfoContext(after, "stopping: what is being answered is waited for", slog.Duration("grace", ShutdownGrace))

		// One grace for everything there is to stop, counted from here.
		grace, cancel := context.WithTimeout(after, ShutdownGrace)
		defer cancel()

		// No new connection on either listener. The HTTP one is drained first,
		// because a page's call is answered by f.Grpc and GracefulStop cuts
		// such a call at once, where it lets one made over gRPC finish.
		l.Close()
		answered := true
		if hs != nil {
			answered = drainHttp(grace, hs)
		}
		answered = stopGrpc(grace, f.Grpc) && answered
		if !answered {
			log.From(after).InfoContext(after, "stopping: the grace ran out, and what was still open was cut", slog.Duration("grace", ShutdownGrace))
		}
	}()

	// Beside this and not in it: once a stop has begun, gRPC's Serve returns
	// when its Stop has, which over TLS closes each connection in turn.
	fell := make(chan error, 2)
	go func() {
		err := f.Grpc.Serve(l)
		if err == nil {
			err = errors.New("grpc: the server stopped")
		}
		fell <- err
	}()
	if hs != nil {
		go func() {
			if f.tls != nil {
				// The certificate is in TLSConfig already.
				fell <- hs.ServeTLS(h, "", "")
			} else {
				fell <- hs.Serve(h)
			}
		}()
	}

	var err error
	select {
	case err = <-fell:
	case <-serving.Done():
	}
	asked := ctx.Err() != nil
	end()

	// What was being answered ends first, and what it read is written after it.
	<-stopped
	last, cancel := context.WithTimeout(after, LastWrite)
	defer cancel()
	if err := s.Access.Flush(last); err != nil {
		log.From(after).ErrorContext(after, "access: the record waiting to be written was lost as the server stopped", "rows", s.Access.Pending(), "err", err)
	}

	if asked {
		// What a listener said is that it was closed, which is the stop itself.
		return nil
	}
	return err
}

// refuseOnceStopped refuses a new call on a gRPC connection once `serving` has
// ended. A connection that is open when the stop begins could go on making them
// until the gRPC server itself is stopped, which is after the HTTP listener has
// drained.
//
// A call an [http.Server] is serving goes through: that listener had taken it
// before it stopped taking any, and answers what it took. gRPC asks a tap of
// such a call since 1.86, and before that asked it only of a call on a
// connection of its own.
func refuseOnceStopped(serving context.Context) tap.ServerInHandle {
	return func(ctx context.Context, _ *tap.Info) (context.Context, error) {
		if serving.Err() != nil && ctx.Value(http.ServerContextKey) == nil {
			return nil, status.Error(codes.Unavailable, "the server is stopping")
		}

		return ctx, nil
	}
}

// Beside runs an app's loops beside what answers its callers, and whichever
// stops first stops the other. A loop that keeps running under a server that is
// going down is a process that will not exit, and a server that goes on
// answering after its outbox drain has died is one that accepts writes it will
// never publish.
//
// A signal tells both at the same moment. A pass of a loop ends with its
// context, and gives its lease back, which a database that does not answer
// holds for seconds; so the loops have [ShutdownLimit] from the stop, as
// [Server.Serve] has. One that has not ended by then does not look at its
// context, and nothing can end it but the process going: it is said and not
// waited for.
func Beside(ctx context.Context, loops, serve func(ctx context.Context) error) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return serve(ctx) })
	g.Go(func() error {
		done := make(chan error, 1)
		go func() { done <- loops(ctx) }()

		select {
		case err := <-done:
			return err
		case <-ctx.Done():
		}
		select {
		case err := <-done:
			return err
		case <-time.After(ShutdownLimit):
			after := context.WithoutCancel(ctx)
			log.From(after).WarnContext(after, "stopping: a loop has not ended, and is not waited for", slog.Duration("within", ShutdownLimit))
			return nil
		}
	})

	return g.Wait()
}

// stopGrpc lets the calls `g` is answering end, and cuts what is still open
// when `grace` is over. It answers whether there was nothing left to cut.
//
// What is cut is waited for [CutGrace] longer, because it has something to say
// on its way out: a stream's last reads are put on the access record as it
// ends. No longer than that, because a handler that does not look at its
// context is one nothing can end, and the process is about to.
func stopGrpc(grace context.Context, g *grpc.Server) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.GracefulStop()
	}()

	select {
	case <-done:
		return true
	case <-grace.Done():
	}

	go g.Stop()
	select {
	case <-done:
	case <-time.After(CutGrace):
	}

	return false
}

// drainHttp lets the calls `srv` is answering end, and cuts what is still open
// when `grace` is over. It answers whether there was nothing left to cut.
//
// Neither half is waited for past the grace: both close connections one after
// another, looking at no context as they do, and one over TLS is given five
// seconds to be told so. What a cut call was doing is `g`'s to wait for
// ([stopGrpc]).
func drainHttp(grace context.Context, srv *http.Server) bool {
	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(grace) }()

	select {
	case err := <-done:
		if err == nil {
			return true
		}
	case <-grace.Done():
	}

	go srv.Close()

	return false
}
