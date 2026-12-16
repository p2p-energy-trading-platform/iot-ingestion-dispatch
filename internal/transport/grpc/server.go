package grpc

import (
	"fmt"
	"log/slog"
	"net"
	"time"

	iotv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/iot/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
)

const gracefulStopTimeout = 5 * time.Second

// Options tunes the server for long-lived streams. Zero values use the defaults.
type Options struct {
	// MaxConcurrentStreams limits open RPCs per client connection (default 1000).
	MaxConcurrentStreams uint32
	// KeepaliveMinTime is the shortest ping interval a client may use without
	// being disconnected for too_many_pings (default 20s). grpc-go's own
	// default, 5 minutes, would reject a gateway that pings every 30s.
	KeepaliveMinTime time.Duration
}

func (o Options) withDefaults() Options {
	if o.MaxConcurrentStreams == 0 {
		o.MaxConcurrentStreams = 1000
	}
	if o.KeepaliveMinTime == 0 {
		o.KeepaliveMinTime = 20 * time.Second
	}
	return o
}

// Services holds the handlers this server registers next to the health service.
type Services struct {
	Iot                iotv1.IotServiceServer
	DeviceRegistration iotv1.DeviceRegistrationServiceServer
}

type Server struct {
	address string
	server  *grpc.Server
	health  *health.Server
	logger  *slog.Logger
}

func New(address string, logger *slog.Logger, services Services, options ...Options) *Server {
	var opts Options
	if len(options) > 0 {
		opts = options[0]
	}
	opts = opts.withDefaults()

	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(4<<20),
		grpc.MaxSendMsgSize(4<<20),
		grpc.ChainUnaryInterceptor(
			UnaryServerRecovery(logger),
			UnaryServerLogger(logger),
		),
		grpc.ChainStreamInterceptor(
			StreamServerRecovery(logger),
			StreamServerLogger(logger),
		),
		grpc.MaxConcurrentStreams(opts.MaxConcurrentStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             opts.KeepaliveMinTime,
			PermitWithoutStream: true,
		}),
		// Find dead clients of idle streams; a stream may send nothing for minutes.
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 2 * time.Minute, Timeout: 20 * time.Second}),
	)

	healthServer := health.NewServer()
	grpc_health_v1.RegisterHealthServer(server, healthServer)

	healthServer.SetServingStatus(
		"",
		grpc_health_v1.HealthCheckResponse_NOT_SERVING,
	)

	if logger == nil {
		logger = slog.Default()
	}

	iotv1.RegisterIotServiceServer(server, services.Iot)
	iotv1.RegisterDeviceRegistrationServiceServer(server, services.DeviceRegistration)

	return &Server{
		address: address,
		server:  server,
		health:  healthServer,
		logger:  logger,
	}
}

func (server *Server) Run() error {
	listener, err := net.Listen("tcp", server.address)

	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}

	server.logger.Info("starting gRPC server", "address", server.address)

	if err := server.server.Serve(listener); err != nil {
		return fmt.Errorf("serve grpc: %w", err)
	}

	return nil
}

func (server *Server) SetReady(ready bool) {
	status := grpc_health_v1.HealthCheckResponse_NOT_SERVING

	if ready {
		status = grpc_health_v1.HealthCheckResponse_SERVING
	}

	server.health.SetServingStatus("", status)
}

func (server *Server) Stop() {

	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		server.server.GracefulStop()
	}()

	timer := time.NewTimer(gracefulStopTimeout)
	defer timer.Stop()

	select {
	case <-stopped:
		server.logger.Info("gRPC server stopped gracefully")
		return
	case <-timer.C:
		server.logger.Warn("gRPC graceful shutdown timed out, forcing stop")
		server.server.Stop()
		<-stopped
	}

}
