// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/bootstrap"
	"github.com/netsy-dev/netsy/v2/internal/buildvars"
	"github.com/netsy-dev/netsy/v2/internal/clientapi"
	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/healthserver"
	"github.com/netsy-dev/netsy/v2/internal/heartbeat"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/mtls"
	"github.com/netsy-dev/netsy/v2/internal/node"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/primary"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/replication"
	"github.com/netsy-dev/netsy/v2/internal/snapshot"
	"github.com/netsy-dev/netsy/v2/internal/watch"
	"github.com/spf13/cobra"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

var (
	flagConfig   string
	flagValidate string
	flagVerbose  bool
	flagVersion  bool
)

var rootCmd = &cobra.Command{
	Use:   "netsy",
	Short: "Netsy",
	Long:  `netsy is an etcd alternative which implements a subset of the etcd API for use with for Kubernetes.`,
}

// init registers flags shared by all Netsy commands.
func init() {
	pflags := rootCmd.PersistentFlags()
	pflags.BoolVarP(&flagVerbose, "verbose", "v", false, "Enable verbose output")
	pflags.BoolVar(&flagVersion, "version", false, "Show version information")
	pflags.StringVar(&flagConfig, "config", "", "Path to JSONC config file (overrides NETSY_CONFIG env var)")
	pflags.StringVar(&flagValidate, "validate", "", "Validate a config file and exit")
}

// NewRootCmd constructs the netsy CLI root command and wires startup behavior into its Run function.
func NewRootCmd() *cobra.Command {
	// Create logger
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		AddSource: true,
		Level:     slog.LevelInfo,
	}))

	// Define root command
	rootCmd.Run = func(cmd *cobra.Command, args []string) {
		var err error

		// Capture start time early for Primary leader election tie-breaking.
		startTime := time.Now().Unix()

		// Register early so SIGINT and SIGTERM can interrupt startup
		// even before we reach the main select loop.
		shutdown, stopSignals := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
		defer stopSignals()

		// Define flags which can be used to override env vars
		flags := config.FlagOverrides{
			ConfigPath: flagConfig,
			Verbose:    flagVerbose,
		}

		// Check for version flag
		if flagVersion {
			fmt.Printf("netsy %s\n", buildvars.BuildVersion())
			if flagVerbose {
				fmt.Printf("build version: %s\n", buildvars.BuildVersion())
				fmt.Printf("build date: %s\n", buildvars.BuildDate())
				fmt.Printf("commit hash: %s\n", buildvars.CommitHash())
				fmt.Printf("commit date: %s\n", buildvars.CommitDate())
				fmt.Printf("commit branch: %s\n", buildvars.CommitBranch())
			}
			return
		}

		// Handle --validate: load + validate config file, print result, exit
		if flagValidate != "" {
			if err := config.ValidateFile(flagValidate, flags); err != nil {
				fmt.Printf("Validation failed: %v\n", err)
				os.Exit(1)
			}
			fmt.Println("Config is valid.")
			return
		}

		// Load and validate config
		c, err := config.Load(flags)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			os.Exit(1)
		}

		// Apply log level filtering based on verbose setting
		filteredLogger := logger
		if c.Verbose {
			filteredLogger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
				AddSource: true,
				Level:     slog.LevelDebug,
			}))
		}

		// Log modes
		if c.Verbose {
			fmt.Println("Verbose output ENABLED")
		}

		// Add cluster_id and node_id as default attributes on all log entries.
		filteredLogger = filteredLogger.With("cluster_id", c.ClusterID, "node_id", c.NodeID)

		// Initialise node state (Loading / Replica)
		state := nodestate.New(filteredLogger)

		// Create Prometheus registry and always-on metrics.
		quorumLabel := "disabled"
		if c.Replication.Quorum != nil {
			switch q := *c.Replication.Quorum; {
			case q == -1:
				quorumLabel = "majority"
			case q > 0:
				quorumLabel = fmt.Sprintf("static:%d", q)
			}
		}
		reg := metrics.NewRegistry()
		stateMetrics := nodestate.NewStateMetrics(buildvars.BuildVersion(), c.ClusterID, c.NodeID, quorumLabel)
		stateMetrics.ProcessStartTime.Set(float64(startTime))
		state.SetMetrics(stateMetrics)
		retryMetrics := metrics.NewRetryMetrics()
		compactionMetrics := metrics.NewCompactionMetrics()
		for _, c := range stateMetrics.Collectors() {
			reg.MustRegister(c)
		}
		for _, c := range retryMetrics.Collectors() {
			reg.MustRegister(c)
		}
		for _, c := range compactionMetrics.Collectors() {
			reg.MustRegister(c)
		}

		// Create role groups for Primary and Replica metrics.
		primaryGroup := metrics.NewRoleGroup(func() bool {
			ps := state.Primary()
			return ps == nodestate.PrimaryStarting || ps == nodestate.PrimaryActive || ps == nodestate.PrimaryDraining
		})
		replicaGroup := metrics.NewRoleGroup(func() bool {
			return state.Primary() == nodestate.PrimaryReplica
		})
		reg.MustRegister(primaryGroup)
		reg.MustRegister(replicaGroup)

		// Create per-package metrics and register them with role groups.
		primaryMetrics := primary.NewMetrics()
		primaryGroup.Add(primaryMetrics.Collectors()...)
		clientMetrics := clientapi.NewMetrics()
		for _, col := range clientMetrics.AlwaysOnCollectors() {
			reg.MustRegister(col)
		}
		replicaMetrics := replication.NewMetrics()
		replicaGroup.Add(replicaMetrics.Collectors()...)
		replicaGroup.Add(clientMetrics.ReplicaCollectors()...)
		storageMetrics := metrics.NewObjectStorageMetrics()
		for _, col := range storageMetrics.Collectors() {
			reg.MustRegister(col)
		}
		bootstrapMetrics := bootstrap.NewMetrics()
		for _, col := range bootstrapMetrics.Collectors() {
			reg.MustRegister(col)
		}

		// Register gRPC interceptor metrics shared by both Client and Peer servers.
		grpcMetrics := grpc_prometheus.NewServerMetrics()
		grpcMetrics.EnableHandlingTimeHistogram()
		reg.MustRegister(grpcMetrics)

		// Start HTTP health server with /metrics endpoint.
		healthSrv, err := healthserver.New(filteredLogger, c.BindHealth, state, reg)
		if err != nil {
			filteredLogger.Error("Failed to start health server", "error", err)
			os.Exit(1)
		}
		healthSrv.Start()
		defer healthSrv.Close()
		filteredLogger.Info("starting health (http) server...", "addr", c.BindHealth)

		// Load certs and keys
		tlsFiles, err := config.LoadTLSFiles(c)
		if err != nil {
			filteredLogger.Error("Failed to load TLS files", "err", err)
			jitterWaitThenExit(filteredLogger)
		}
		if err := mtls.ValidateLocalNodeCertificates(c, tlsFiles); err != nil {
			filteredLogger.Error("Invalid local TLS certificates", "err", err)
			jitterWaitThenExit(filteredLogger)
		}
		tlsConfigClientAPI, err := mtls.NewServerTLSConfig(c, tlsFiles, mtls.RoleClient)
		if err != nil {
			filteredLogger.Error("Failed to construct client API TLS config", "err", err)
			jitterWaitThenExit(filteredLogger)
		}
		tlsConfigPeerAPI, err := mtls.NewServerTLSConfig(c, tlsFiles, mtls.RolePeer)
		if err != nil {
			filteredLogger.Error("Failed to construct peer API TLS config", "err", err)
			jitterWaitThenExit(filteredLogger)
		}
		tlsConfigPeerClient, err := mtls.NewClientTLSConfig(tlsFiles)
		if err != nil {
			filteredLogger.Error("Failed to construct peer client TLS config", "err", err)
			jitterWaitThenExit(filteredLogger)
		}

		// Interrupt registration and catch-up on shutdown. Once serving, keep
		// background services alive until the Primary has drained.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		interruptBootstrap := context.AfterFunc(shutdown, cancel)

		// Create object storage client.
		storageClient, storageCleanup, err := datastore.OpenBucket(shutdown, c.Storage)
		if err != nil {
			filteredLogger.Error("Failed to create storage client", "error", err)
			os.Exit(1)
		}
		defer storageCleanup()

		electionStore, electionCleanup, err := primary.OpenElectionStore(shutdown, c.Election, storageClient)
		if err != nil {
			filteredLogger.Error("Failed to open election store", "error", err)
			jitterWaitThenExit(filteredLogger)
		}
		defer electionCleanup()

		// Instantiate database
		db := localdb.New(fmt.Sprintf("%s/db.sqlite3", c.DataDir))
		err = db.Connect()
		if err != nil {
			filteredLogger.Error("db.Connect error", "error", err)
			jitterWaitThenExit(filteredLogger)
		}
		filteredLogger.Info("local_db_initialized", "path", fmt.Sprintf("%s/db.sqlite3", c.DataDir))
		healthSrv.SetDatabase(db)

		// Construct the snapshot worker early so the Primary server can hold a
		// stable reference to it during bootstrap and later role transitions.
		snapshotMetrics := snapshot.NewMetrics()
		primaryGroup.Add(snapshotMetrics.Collectors()...)
		cleaner := snapshot.NewCleaner(filteredLogger, c, storageClient, snapshotMetrics)
		defer cleaner.Stop()
		snapshotWorker := snapshot.NewWorker(filteredLogger, c, db, storageClient, cleaner, snapshotMetrics, storageMetrics)
		defer snapshotWorker.Stop()

		// watchManager is shared by the Client API server (watch event
		// distribution), Primary (compaction watch-admission gating), and
		// Node server (min watch revision queries).
		watchManager := watch.NewManager(filteredLogger.With("component", "watch"), db)

		// Create peer manager for outbound connections. Constructed before the
		// Primary server because the compaction scheduler dials each node's
		// Node service to query minimum watch revisions.
		peerManager := peerclient.NewManager(
			filteredLogger.With("component", "peer-manager"),
			c.NodeID,
			tlsConfigPeerClient,
			state,
		)
		defer peerManager.Close()

		// Construct the Primary server before bootstrap so the same instance can
		// be wired into peer/client services now and activated later on election.
		primarySrv, err := primary.NewServer(
			filteredLogger.With("component", "primary"),
			c,
			db,
			snapshotWorker,
			storageClient,
			state,
			peerManager,
			watchManager,
			primaryMetrics,
			compactionMetrics,
			retryMetrics,
			storageMetrics,
		)
		if err != nil {
			filteredLogger.Error("Failed to create primary server", "error", err)
			os.Exit(1)
		}
		primarySrv.AttachCleaner(cleaner)

		electionRunner, err := primarySrv.NewElection(filteredLogger, electionStore, tlsFiles.ServerCert, startTime)
		if err != nil {
			filteredLogger.Error("Failed to create election runner", "error", err)
			jitterWaitThenExit(filteredLogger)
		}

		// Construct the client API server before bootstrap so its watch
		// notifier can be used by the replication follower, but do not
		// start serving client traffic until bootstrap completes.
		gopts := []grpc.ServerOption{
			grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
				MinTime:             embed.DefaultGRPCKeepAliveMinTime,
				PermitWithoutStream: false,
			}),
			grpc.KeepaliveParams(keepalive.ServerParameters{
				Time:    embed.DefaultGRPCKeepAliveInterval,
				Timeout: embed.DefaultGRPCKeepAliveTimeout,
			}),
			grpc.StreamInterceptor(grpcMetrics.StreamServerInterceptor()),
			grpc.UnaryInterceptor(grpcMetrics.UnaryServerInterceptor()),
		}
		gopts = append(gopts, grpc.Creds(credentials.NewTLS(tlsConfigClientAPI)))
		grpcServer := grpc.NewServer(gopts...)
		clientApiServer := clientapi.NewServer(filteredLogger, c, db, grpcServer, primarySrv, peerManager, watchManager, state, clientMetrics)

		// Create heartbeat sender (started after follower is constructed
		// so the self-degradation callback can reference it).
		heartbeatSender := heartbeat.NewSender(
			filteredLogger.With("component", "heartbeat"),
			&proto.RegisterNodeRequest{NodeId: c.NodeID, ClientAdvertiseAddress: c.AdvertiseClient, PeerAdvertiseAddress: c.AdvertisePeer},
			state,
			peerManager,
			db,
			startTime,
			c.Membership.HeartbeatInterval.Duration,
			retryMetrics,
		)

		// Create the replication follower.
		follower := replication.NewFollower(
			filteredLogger.With("component", "follower"),
			c.NodeID,
			state,
			peerManager,
			db,
			heartbeatSender,
			watchManager,
			replicaMetrics,
			compactionMetrics,
			retryMetrics,
		)

		healthSrv.SetReplicaReady(follower.CaughtUp)
		snapshotWorker.SetWriteCheck(primarySrv.CheckWriteLease)
		peerManager.SetPrimaryChangeFunc(func(local bool) {
			if local {
				follower.Stop()
			} else if state.Health() != nodestate.HealthLoading {
				if err := follower.Start(ctx); err != nil {
					filteredLogger.Error("failed to start follower", "error", err)
				}
			}
		})
		// Keep renewing during shutdown until deregistration is complete.
		if err := electionRunner.Start(context.WithoutCancel(ctx)); err != nil {
			filteredLogger.Error("Failed to start election runner", "error", err)
			jitterWaitThenExit(filteredLogger)
		}

		heartbeatDone := make(chan struct{})
		go func() {
			defer close(heartbeatDone)
			heartbeatSender.Run(ctx)
		}()

		// Complete node loading and backfill before serving client traffic.
		bootstrapResult, err := bootstrap.Run(
			ctx,
			filteredLogger.With("component", "bootstrap"),
			c,
			state,
			db,
			storageClient,
			peerManager,
			electionRunner,
			follower,
			watchManager,
			bootstrapMetrics,
			storageMetrics,
		)
		interruptBootstrap()
		if err != nil {
			cancel()
			follower.Stop()
			stopCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			electionRunner.Stop(stopCtx)
			stop()
			if shutdown.Err() != nil {
				filteredLogger.Error("shutdown during bootstrap, keep the local data for recovery")
				os.Exit(1)
			}
			filteredLogger.Error("bootstrap failed", "error", err)
			jitterWaitThenExit(filteredLogger)
		}
		heartbeatSender.EnableRecovery(follower.CaughtUp)

		snapshotWorker.InitializeWithSnapshot(bootstrapResult.LatestSnapshotInfo)
		cleaner.InitializeWithSnapshot(bootstrapResult.LatestSnapshotInfo)
		cleaner.Start()
		snapshotWorker.Start()

		// Create Node gRPC server
		nodeSrv := node.NewServer(
			filteredLogger.With("component", "node-server"),
			c.NodeID,
			startTime,
			state,
			db,
			peerManager,
			watchManager,
		)

		nodeSrv.SetOnHandover(electionRunner.Wake)
		nodeSrv.SetOnStarting(heartbeatSender.ProbeStarting)
		// Setup and run Peer gRPC server (Primary and Node services)
		peerOpts := []grpc.ServerOption{
			grpc.Creds(credentials.NewTLS(tlsConfigPeerAPI)),
			grpc.StreamInterceptor(grpcMetrics.StreamServerInterceptor()),
			grpc.UnaryInterceptor(grpcMetrics.UnaryServerInterceptor()),
		}
		peerGRPCServer := grpc.NewServer(peerOpts...)
		proto.RegisterPrimaryServer(peerGRPCServer, primarySrv)
		proto.RegisterNodeServer(peerGRPCServer, nodeSrv)
		pb.RegisterKVServer(peerGRPCServer, primary.NewPeerKVServer(clientApiServer.ApplyTxn))
		peerListener, err := net.Listen("tcp", c.BindPeer)
		if err != nil {
			filteredLogger.Error("Unable to create peer gRPC server listener", "err", err)
			os.Exit(1)
		}
		filteredLogger.Info("starting peer (grpc) server...", "addr", c.BindPeer)
		peerShutdownCh := make(chan error, 1)
		go func() {
			peerShutdownCh <- peerGRPCServer.Serve(peerListener)
		}()
		electionRunner.Loaded()

		// Run gRPC server with the etcd-compatible client API after the
		// node has completed bootstrap and become Healthy.
		grpcListener, err := net.Listen("tcp", c.BindClient)
		if err != nil {
			filteredLogger.Error("Unable to create gRPC server listener", "err", err)
			os.Exit(1)
		}
		filteredLogger.Info("starting client (grpc) server...", "addr", c.BindClient)
		shutdownCh := make(chan error, 1)
		go func() {
			shutdownCh <- grpcServer.Serve(grpcListener)
		}()

		// Block until SIGTERM/SIGINT or gRPC server error
		select {
		case <-shutdown.Done():
			filteredLogger.Info("starting shutdown", "reason", context.Cause(shutdown))
		case err := <-shutdownCh:
			filteredLogger.Error("client grpc server failed, starting shutdown", "error", err)
		case err := <-peerShutdownCh:
			filteredLogger.Error("peer grpc server failed, starting shutdown", "error", err)
		}
		stopSignals()

		// If this node is the Primary, drain writes and flush the chunk
		// buffer to object storage before proceeding with deregistration.
		drainCtx, drainCancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := electionRunner.Drain(drainCtx); err != nil {
			filteredLogger.Error("primary graceful drain failed, leaving registration for recovery", "error", err)
			os.Exit(1)
		}
		drainCancel()
		cancel()
		<-heartbeatDone
		follower.Stop()
		if state.Health() != nodestate.HealthDegraded {
			if err := state.SetHealth(nodestate.HealthDegraded); err != nil {
				filteredLogger.Error("failed to transition health to degraded", "error", err)
			}
		}

		// Create a timeout for deregistration
		deregCtx, deregCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer deregCancel()

		if ec := peerManager.PrimaryClient(); ec != nil {
			if _, err := ec.DeregisterNode(deregCtx, &proto.DeregisterNodeRequest{NodeId: c.NodeID}); err != nil {
				filteredLogger.Error("deregistration RPC failed", "error", err)
			}
		}

		electionRunner.Handover()
		electionRunner.Stop(deregCtx)
		// Close API servers and exit
		clientApiServer.Close()
		peerGRPCServer.GracefulStop()

		// A lost RPC reply doesn't tell us whether the Primary removed us.
		// Check after the election and heartbeat workers can no longer register us.
		verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = discovery.ReadNodeRegistration(verifyCtx, storageClient, c.NodeID)
		verifyCancel()
		if err == nil {
			filteredLogger.Error("node still registered, keep the local data for recovery")
			os.Exit(1)
		}
		if !errors.Is(err, storage.ErrNotFound) {
			filteredLogger.Error("could not verify deregistration, keep the local data for recovery", "error", err)
			os.Exit(1)
		}
		filteredLogger.Info("exiting")
	}

	return rootCmd
}

// jitterWaitThenExit staggers restarts when several nodes fail together.
func jitterWaitThenExit(logger *slog.Logger) {
	waitFor := time.Duration(rand.Intn(10)) * time.Second
	logger.Info("waiting before exiting", "wait", waitFor)
	time.Sleep(waitFor)
	logger.Info("exiting...")
	os.Exit(1)
}
