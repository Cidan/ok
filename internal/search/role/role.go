// Package role assembles ok search: its PostgreSQL shard metadata store, local mmap shard cache,
// gRPC Search service, and leader-elected background Indexer.
package role

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/Cidan/ok/internal/authz"
	"github.com/Cidan/ok/internal/blob"
	"github.com/Cidan/ok/internal/config"
	"github.com/Cidan/ok/internal/credential"
	"github.com/Cidan/ok/internal/dial"
	"github.com/Cidan/ok/internal/idclient"
	"github.com/Cidan/ok/internal/pgdb"
	"github.com/Cidan/ok/internal/search/index"
	"github.com/Cidan/ok/internal/search/service"
	"github.com/Cidan/ok/internal/serve/authn"
	"github.com/Cidan/ok/internal/serve/node"
	identitypb "github.com/Cidan/ok/proto/ok/identity/v1"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

// Role is ok search, assembled.
type Role struct {
	Root     node.Node
	Resolver *authn.Resolver
	Engine   *index.Engine
	Indexer  *index.Indexer
	closers  []func()
}

// Close releases what the role holds.
func (r *Role) Close() {
	for i := len(r.closers) - 1; i >= 0; i-- {
		r.closers[i]()
	}
}

// Options shape how ok search runs beside its configuration.
type Options struct {
	Dev      bool
	Pool     *pgxpool.Pool
	Blobs    blob.Store
	CacheDir string
	Identity grpc.ClientConnInterface
	SCM      grpc.ClientConnInterface
	Roots    *idclient.Roots
}

// Build assembles ok search from its configuration.
func Build(ctx context.Context, cfg *config.Config, opts Options) (*Role, error) {
	r := &Role{}
	ok := false
	defer func() {
		if !ok {
			r.Close()
		}
	}()

	idConn := opts.Identity
	scmMeta := opts.SCM
	var scmStores []grpc.ClientConnInterface
	if scmMeta != nil {
		scmStores = []grpc.ClientConnInterface{scmMeta}
	}

	if idConn == nil || scmMeta == nil {
		if cfg.Services.Identity == "" || cfg.Services.SCM == "" {
			return nil, errors.New("services.identity and services.scm are required for ok search")
		}
		o, err := dialOptions(cfg, opts)
		if err != nil {
			return nil, err
		}
		if idConn == nil {
			c, err := dial.Dial(cfg.Services.Identity, o)
			if err != nil {
				return nil, fmt.Errorf("dialing %s: %w", cfg.Services.Identity, err)
			}
			r.closers = append(r.closers, func() { _ = c.Close() })
			idConn = c
		}
		if scmMeta == nil {
			c, err := dial.Dial(cfg.Services.SCM, o)
			if err != nil {
				return nil, fmt.Errorf("dialing %s: %w", cfg.Services.SCM, err)
			}
			r.closers = append(r.closers, func() { _ = c.Close() })
			scmMeta = c
			for range 2 {
				sc, err := dial.Dial(cfg.Services.SCM, o)
				if err != nil {
					return nil, fmt.Errorf("dialing %s (store): %w", cfg.Services.SCM, err)
				}
				r.closers = append(r.closers, func() { _ = sc.Close() })
				scmStores = append(scmStores, sc)
			}
		}
	}

	pool := opts.Pool
	if pool == nil {
		dsn, err := config.Secret(cfg.Database.URLFile)
		if err != nil {
			return nil, fmt.Errorf("database.url_file: %w", err)
		}
		if dsn == "" {
			return nil, errors.New("database.url_file names no database")
		}
		pool, err = pgdb.Open(ctx, dsn, index.Schema, cfg.Database.MaxConnections)
		if err != nil {
			return nil, err
		}
		r.closers = append(r.closers, pool.Close)
	}
	st, err := index.OpenStore(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("ok search store: %w", err)
	}

	blobs := opts.Blobs
	if blobs == nil {
		objCfg := cfg.Search.Objects
		field := "search.objects"
		if objCfg.Type == "" && objCfg.Bucket == "" && objCfg.Dir == "" {
			objCfg = cfg.SCM.Objects
			field = "scm.objects"
		}
		blobs, err = objCfg.Open(ctx, field, opts.Dev)
		if err != nil {
			return nil, fmt.Errorf("ok search objects: %w", err)
		}
	}

	cacheDir := opts.CacheDir
	if cacheDir == "" {
		cacheDir = cfg.Search.CacheDir
	}
	if cacheDir == "" {
		cacheDir = filepath.Join(os.TempDir(), "ok-search")
	}
	cache, err := index.NewShardCache(cacheDir, blobs)
	if err != nil {
		return nil, fmt.Errorf("open shard cache %q: %w", cacheDir, err)
	}
	r.closers = append(r.closers, func() { _ = cache.Close() })

	roots := opts.Roots
	if roots == nil {
		roots = idclient.NewRoots(idConn)
	}
	r.Resolver = authn.NewResolver(authn.Config{
		Directory:     idclient.NewDirectory(idConn),
		Credentials:   credential.NewVerifier(roots.Pool),
		TrustedHeader: cfg.Identity.TrustedHeader,
		Dev:           opts.Dev,
		Roles:         idclient.Roles(cfg),
	})

	scmClient := index.NewGRPCSCMWithStoreConns(scmMeta, scmStores...)
	checker := authz.NewChecker(identitypb.NewAuthorizationClient(idConn))
	r.Engine = index.NewEngine(st, cache, scmClient)
	r.Indexer = index.NewIndexer(st, blobs, cache, scmClient, slog.Default())

	svcNode := &searchService{srv: service.New(r.Engine, checker)}
	idxNode := &indexerApp{ix: r.Indexer}
	warmNode := &warmerApp{engine: r.Engine}
	r.Root = &assembly{deps: []node.Node{svcNode, idxNode, warmNode}}
	ok = true
	return r, nil
}

func dialOptions(cfg *config.Config, opts Options) (dial.Options, error) {
	o, err := idclient.Options(cfg.Services)
	if err != nil {
		return dial.Options{}, err
	}
	if opts.Dev && cfg.Workload.TokenFile == "" && cfg.Workload.CredentialDir == "" {
		short := cfg.Roles.Search
		if short == "" {
			short = "search.ok"
		}
		o.DevPrincipal = cfg.RobotName(short)
	} else if o.Credential, err = idclient.Credential(cfg, o); err != nil {
		return dial.Options{}, err
	}
	return o, nil
}

type searchService struct {
	srv *service.Server
}

var _ node.Service = (*searchService)(nil)

func (*searchService) Name() string                 { return "ok/search/service" }
func (*searchService) Dependencies() []node.Node    { return nil }
func (*searchService) Setup(context.Context) error  { return nil }
func (*searchService) Healthy(context.Context) bool { return true }
func (s *searchService) RegisterRPC(_ context.Context, reg grpc.ServiceRegistrar) error {
	searchpb.RegisterSearchServer(reg, s.srv)
	return nil
}

type indexerApp struct {
	ix *index.Indexer
}

var _ node.Application = (*indexerApp)(nil)

func (*indexerApp) Name() string                 { return "ok/search/indexer" }
func (*indexerApp) Dependencies() []node.Node    { return nil }
func (*indexerApp) Setup(context.Context) error  { return nil }
func (*indexerApp) Healthy(context.Context) bool { return true }
func (a *indexerApp) Start(ctx context.Context) error {
	return a.ix.Run(ctx)
}

type warmerApp struct {
	engine *index.Engine
}

var _ node.Application = (*warmerApp)(nil)

func (*warmerApp) Name() string                 { return "ok/search/warmer" }
func (*warmerApp) Dependencies() []node.Node    { return nil }
func (*warmerApp) Setup(context.Context) error  { return nil }
func (*warmerApp) Healthy(context.Context) bool { return true }
func (a *warmerApp) Start(ctx context.Context) error {
	return a.engine.WarmLoop(ctx, slog.Default())
}

type assembly struct {
	deps []node.Node
}

func (*assembly) Name() string                 { return "ok/search" }
func (a *assembly) Dependencies() []node.Node  { return a.deps }
func (*assembly) Setup(context.Context) error  { return nil }
func (*assembly) Healthy(context.Context) bool { return true }
