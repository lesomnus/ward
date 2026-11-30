package cmd

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/lesomnus/otx/log"
	"github.com/protobuf-orm/ent/dialect"
	entsql "github.com/protobuf-orm/ent/dialect/sql"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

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

	return s, nil
}

func (s *Server) Close() error { return s.Db.Close() }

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
		WithUnary(auth.InterceptorUnary(h, Resolver(s.Ungated), Everyone)).
		WithStream(auth.InterceptorStream(h, Resolver(s.Ungated), Everyone)).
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
}

// Front builds what Serve answers on.
func (s *Server) Front(ctx context.Context, c Config) (*Front, error) {
	g, err := s.Grpc(ctx, c)
	if err != nil {
		return nil, err
	}

	f := &Front{Grpc: g}
	if c.Http.Serves() {
		m, err := web.New(c.Http, g)
		if err != nil {
			return nil, err
		}
		f.Web = m
	}

	return f, nil
}

// Serve answers on l with f.Grpc and, when h is not nil, on h with f.Web,
// until ctx is done or one of them fails.
func (s *Server) Serve(ctx context.Context, f *Front, l net.Listener, h net.Listener) error {
	eg, ctx := errgroup.WithContext(ctx)

	stopped := make(chan struct{})
	eg.Go(func() error {
		<-ctx.Done()
		f.Grpc.GracefulStop()
		close(stopped)
		return nil
	})
	eg.Go(func() error {
		err := f.Grpc.Serve(l)
		if ctx.Err() != nil {
			<-stopped
			return nil
		}
		if err == nil {
			err = errors.New("grpc: the server stopped")
		}
		return err
	})

	if h != nil {
		hs := &http.Server{Handler: f.Web, ReadHeaderTimeout: 10 * time.Second}
		eg.Go(func() error {
			<-ctx.Done()
			// A Follow a page holds open is still a request, so waiting for
			// it would be waiting for the page to close; it gets a moment.
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := hs.Shutdown(last); err != nil {
				return hs.Close()
			}
			return nil
		})
		eg.Go(func() error {
			err := hs.Serve(h)
			if errors.Is(err, http.ErrServerClosed) && ctx.Err() != nil {
				return nil
			}
			return err
		})
	}

	err := eg.Wait()

	last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.Access.Flush(last); err != nil {
		log.From(ctx).ErrorContext(ctx, "access: the record waiting to be written was lost as the server stopped", "rows", s.Access.Pending(), "err", err)
	}

	return err
}
