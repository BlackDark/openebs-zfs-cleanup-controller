package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	zfsv1 "github.com/blackdark/openebs-zfsvolume-cleanup-controller/pkg/apis/zfs/v1"
	clientpkg "github.com/blackdark/openebs-zfsvolume-cleanup-controller/pkg/client"
	"github.com/blackdark/openebs-zfsvolume-cleanup-controller/pkg/config"
	"github.com/blackdark/openebs-zfsvolume-cleanup-controller/pkg/controller"
	uberzap "go.uber.org/zap"
	zapcore "go.uber.org/zap/zapcore"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")

	// Version information - can be set at build time using -ldflags
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(zfsv1.AddToScheme(scheme))
}

func main() {
	var mode string
	var metricsAddr string
	var enableLeaderElection bool
	var leaderElectionNamespace string
	var probeAddr string
	var showVersion bool
	var gracefulShutdownTimeout string
	var timeout string

	flag.StringVar(&mode, "mode", "controller", "Mode to run in: 'controller' for long-running service, 'cronjob' for one-time execution")

	flag.StringVar(&metricsAddr, "metrics-bind-address", "",
		"The address the metric endpoint binds to. Defaults to :METRICS_PORT.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", "",
		"The address the probe endpoint binds to. Defaults to :PROBE_PORT.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace of the leader election lease. Required out of cluster, detected in cluster.")
	flag.StringVar(&gracefulShutdownTimeout, "graceful-shutdown-timeout", "30s", "Maximum time to wait for graceful shutdown")

	flag.StringVar(&timeout, "timeout", "5m", "Maximum execution time for the cleanup job (cronjob mode only)")

	flag.BoolVar(&showVersion, "version", false, "Print version and exit")

	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)

	flag.Parse()

	if showVersion {
		fmt.Printf("🚀 OpenEBS ZFS Cleanup Controller Version %s\n", version)
		fmt.Printf("Commit: %s\n", commit)
		fmt.Printf("Built: %s\n", date)
		os.Exit(0)
	}

	cfg, err := config.LoadConfig()
	if err != nil {
		// The logger is only set up from this configuration, so setupLog would drop the message.
		fmt.Fprintln(os.Stderr, "failed to load configuration:", err)
		os.Exit(1)
	}

	switch strings.ToLower(cfg.LogLevel) {
	case "debug":
		opts.Level = zapcore.DebugLevel
	case "info":
		opts.Level = zapcore.InfoLevel
	case "warn":
		opts.Level = zapcore.WarnLevel
	case "error":
		opts.Level = zapcore.ErrorLevel
	default:
		opts.Level = zapcore.InfoLevel
	}

	applyLogFormat(&opts, cfg.LogFormat)
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	setupLog.Info("Loaded configuration settings",
		"DryRun", cfg.DryRun,
		"ReconcileInterval", cfg.ReconcileInterval.String(),
		"ReconcileTimeout", cfg.ReconcileTimeout.String(),
		"ListOperationTimeout", cfg.ListOperationTimeout.String(),
		"MaxConcurrentReconciles", cfg.MaxConcurrentReconciles,
		"RetryBackoffBase", cfg.RetryBackoffBase.String(),
		"MaxRetryAttempts", cfg.MaxRetryAttempts,
		"APIRateLimit", cfg.APIRateLimit,
		"APIBurst", cfg.APIBurst,
		"NamespaceFilter", cfg.NamespaceFilter,
		"LabelSelector", cfg.LabelSelector,
		"MetricsPort", cfg.MetricsPort,
		"ProbePort", cfg.ProbePort,
		"EnableLeaderElection", cfg.EnableLeaderElection,
		"LogLevel", cfg.LogLevel,
		"LogFormat", cfg.LogFormat,
	)

	switch mode {
	case "cronjob":
		cfg.CronJobMode = true
		setupLog.Info("Running in cronjob mode - one-time cleanup execution")
	case "controller":
		cfg.CronJobMode = false
		setupLog.Info("Running in controller mode - long-running service")
	default:
		setupLog.Error(nil, "invalid mode specified, exiting main()", "mode", mode, "validModes", []string{"controller", "cronjob"})
		os.Exit(1)
	}

	setupLog.Info("ZFSVolume Cleanup Controller starting",
		"version", version,
		"mode", mode,
		"configuration", cfg.String())

	if cfg.DryRun {
		setupLog.Info("DRY-RUN MODE ENABLED - No actual deletions will be performed")
	}

	if mode == "cronjob" {
		runCronJob(cfg, version, timeout)
	} else {
		effectiveMetricsAddr := bindAddress(metricsAddr, cfg.MetricsPort)
		effectiveProbeAddr := bindAddress(probeAddr, cfg.ProbePort)
		if err := validateBindAddresses(effectiveMetricsAddr, effectiveProbeAddr); err != nil {
			setupLog.Error(err, "invalid bind addresses", "metricsAddr", effectiveMetricsAddr, "probeAddr", effectiveProbeAddr)
			os.Exit(1)
		}
		runController(cfg, version, effectiveMetricsAddr, effectiveProbeAddr,
			enableLeaderElection || cfg.EnableLeaderElection,
			leaderElectionNamespace, gracefulShutdownTimeout)
	}
}

// bindAddress prefers the command line flag over the port from the environment
func bindAddress(flagValue string, port int) string {
	if flagValue != "" {
		return flagValue
	}
	return fmt.Sprintf(":%d", port)
}

func validateBindAddresses(metricsAddr, probeAddr string) error {
	if err := validateBindAddress("metrics", metricsAddr); err != nil {
		return err
	}
	if err := validateBindAddress("health probe", probeAddr); err != nil {
		return err
	}
	if metricsAddr != "0" && probeAddr != "0" && metricsAddr == probeAddr {
		return fmt.Errorf("metrics and health probe bind addresses must differ (both %q)", metricsAddr)
	}
	return nil
}

func validateBindAddress(name, addr string) error {
	if addr == "0" {
		return nil
	}
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid %s bind address %q: %w", name, addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s port in %q: must be between 1 and 65535", name, addr)
	}
	return nil
}

// applyLogFormat sets the encoder from LOG_FORMAT unless --zap-encoder chose one
func applyLogFormat(opts *zap.Options, format string) {
	if opts.NewEncoder != nil {
		return
	}
	// NewEncoder, not Encoder: only then do the RFC3339 default and --zap-time-encoding apply.
	opts.NewEncoder = func(options ...zap.EncoderConfigOption) zapcore.Encoder {
		config, build := uberzap.NewProductionEncoderConfig(), zapcore.NewJSONEncoder
		if strings.EqualFold(format, "text") {
			config, build = uberzap.NewDevelopmentEncoderConfig(), zapcore.NewConsoleEncoder
		}
		for _, option := range options {
			option(&config)
		}
		return build(config)
	}
}

func runCronJob(cfg *config.Config, version, timeout string) {
	timeoutDuration, err := time.ParseDuration(timeout)
	if err != nil {
		setupLog.Error(err, "invalid timeout duration")
		os.Exit(1)
	}

	setupLog.Info("starting one-time cleanup job", "timeout", timeoutDuration)

	ctx, cancel := context.WithTimeout(context.Background(), timeoutDuration)
	defer cancel()

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)

	signalCtx, signalCancel := context.WithCancel(ctx)
	defer signalCancel()

	go func() {
		sig := <-signalChan
		setupLog.Info("Received shutdown signal, initiating graceful shutdown", "signal", sig.String())
		signalCancel()
	}()

	k8sConfig := ctrl.GetConfigOrDie()
	k8sClient, err := client.New(k8sConfig, client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "unable to create client")
		os.Exit(1)
	}

	reconciler := controller.NewZFSVolumeReconciler(
		k8sClient,
		scheme,
		cfg,
		ctrl.Log.WithName("cronjob"),
	)

	startTime := time.Now()
	result, err := reconciler.ExecuteCleanup(signalCtx)
	duration := time.Since(startTime)
	if result == nil {
		result = &controller.ReconcileResult{}
	}

	if err != nil {
		if signalCtx.Err() == context.Canceled {
			setupLog.Info("cleanup job interrupted by shutdown signal",
				"duration", duration,
				"orphanedFound", len(result.OrphanedVolumes),
				"deleted", len(result.DeletedVolumes),
				"failed", len(result.FailedDeletions),
				"errors", len(result.ProcessingErrors),
				"exitCode", 130) // Standard exit code for SIGINT
			os.Exit(130)
		}

		setupLog.Error(err, "cleanup job failed",
			"duration", duration,
			"orphanedFound", len(result.OrphanedVolumes),
			"deleted", len(result.DeletedVolumes),
			"failed", len(result.FailedDeletions),
			"errors", len(result.ProcessingErrors),
			"exitCode", 1)
		os.Exit(1)
	}

	setupLog.Info("cleanup job completed successfully",
		"duration", duration,
		"orphanedVolumesFound", len(result.OrphanedVolumes),
		"volumesDeleted", len(result.DeletedVolumes),
		"deletionsFailed", len(result.FailedDeletions),
		"processingErrors", len(result.ProcessingErrors),
		"orphanedVolumes", result.OrphanedVolumes,
		"deletedVolumes", result.DeletedVolumes,
		"failedDeletions", result.FailedDeletions)

	if len(result.ProcessingErrors) > 0 {
		setupLog.Info("processing errors encountered during cleanup",
			"errorCount", len(result.ProcessingErrors))
		for i, procErr := range result.ProcessingErrors {
			setupLog.Error(procErr, "processing error", "errorIndex", i)
		}
	}

	if len(result.FailedDeletions) > 0 || len(result.ProcessingErrors) > 0 {
		setupLog.Info("cleanup completed with some errors", "exitCode", 1)
		os.Exit(1)
	}

	setupLog.Info("cleanup completed successfully", "exitCode", 0)
}

func runController(cfg *config.Config, version, metricsAddr, probeAddr string, enableLeaderElection bool,
	leaderElectionNamespace, gracefulShutdownTimeout string) {
	shutdownTimeout, err := time.ParseDuration(gracefulShutdownTimeout)
	if err != nil {
		setupLog.Error(err, "invalid graceful shutdown timeout")
		os.Exit(1)
	}

	setupLog.Info("Controller startup: initializing manager and reconciler",
		"version", version,
		"metricsAddr", metricsAddr,
		"probeAddr", probeAddr,
		"gracefulShutdownTimeout", shutdownTimeout,
	)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress:        probeAddr,
		LeaderElection:                enableLeaderElection,
		LeaderElectionID:              "zfsvolume-cleanup-controller",
		LeaderElectionNamespace:       leaderElectionNamespace,
		GracefulShutdownTimeout:       &shutdownTimeout,
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	if err := setupHealthChecks(mgr, cfg); err != nil {
		setupLog.Error(err, "unable to set up health checks")
		os.Exit(1)
	}

	reconciler := controller.NewZFSVolumeReconciler(
		mgr.GetClient(),
		mgr.GetScheme(),
		cfg,
		ctrl.Log.WithName("controllers"),
	)

	if err = reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "ZFSVolume")
		os.Exit(1)
	}

	setupLog.Info("controller manager configured successfully",
		"reconcileInterval", cfg.ReconcileInterval,
		"maxConcurrentReconciles", cfg.MaxConcurrentReconciles,
		"retryBackoffBase", cfg.RetryBackoffBase,
		"maxRetryAttempts", cfg.MaxRetryAttempts,
		"apiRateLimit", cfg.APIRateLimit,
		"apiBurst", cfg.APIBurst,
		"metricsAddress", metricsAddr,
		"probeAddress", probeAddr,
		"leaderElection", enableLeaderElection,
		"gracefulShutdownTimeout", shutdownTimeout)

	setupLog.Info("starting long-running service manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}

	setupLog.Info("controller manager shutdown completed")
}

// setupHealthChecks configures enhanced health and readiness checks
func setupHealthChecks(mgr ctrl.Manager, cfg *config.Config) error {
	livenessCheck := func(req *http.Request) error {
		return nil
	}

	readinessCheck := func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), 10*time.Second)
		defer cancel()

		// Use the uncached API reader so readiness verifies live API server and CRD access.
		if err := clientpkg.ValidateZFSVolumeCRD(ctx, mgr.GetAPIReader()); err != nil {
			return fmt.Errorf("ZFSVolume CRD validation failed: %w", err)
		}

		return nil
	}

	if err := mgr.AddHealthzCheck("controller-liveness", livenessCheck); err != nil {
		return fmt.Errorf("failed to add liveness check: %w", err)
	}

	if err := mgr.AddReadyzCheck("api-connectivity", readinessCheck); err != nil {
		return fmt.Errorf("failed to add readiness check: %w", err)
	}

	return nil
}
