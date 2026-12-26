package bridge

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/JHinW/net_world/core/client"
	"github.com/JHinW/net_world/core/identity"
	"github.com/JHinW/net_world/core/logging"

	"tailscale.com/types/logger"
)

// BridgeApp [Application Layer] orchestrates identity.IdentityVault, InboundGateway, OutboundMultiplexer,
// and client.StandaloneClient to run the unified single-process Tailcat Mesh gateway or execute standalone client subcommands.
type BridgeApp struct {
	Vault                 *identity.IdentityVault
	ServerKeyPath         string
	ClientKeyPath         string
	SSHIdentityFile       string
	ServePortsSpec        string
	AddrFile              string
	SSHMode               string
	SSHAuthorizedKeysSpec string
	AllowedClientsSpec    string
	ControlPort           uint16
	GatewayListen         string
	GatewayPeers          string
	GatewayPorts          string
	RelayMap              string
	LogFile               string
	LogMaxBytes           int64
	LogBackups            int
	Verbose               bool
	logOnce               sync.Once
	logWriter             *logging.RotateWriter
}

func (a *BridgeApp) logf() logger.Logf {
	if a.LogFile != "" {
		a.logOnce.Do(func() {
			w, err := logging.NewRotateWriter(a.LogFile, a.LogMaxBytes, a.LogBackups)
			if err != nil {
				log.Printf("mesh: log-file open failed: %v", err)
				return
			}
			a.logWriter = w
		})
		if a.logWriter != nil {
			return func(format string, args ...any) {
				fmt.Fprintf(a.logWriter, format+"\n", args...)
				if a.Verbose {
					log.Printf(format, args...)
				}
			}
		}
	}
	if a.Verbose {
		return log.Printf
	}
	return logger.Discard
}

// StandaloneClient constructs a CLI client with the configured key fallback and logging.
func (a *BridgeApp) StandaloneClient() *client.StandaloneClient {
	clientKey := a.ClientKeyPath
	if clientKey == "" {
		clientKey = a.ServerKeyPath
	}
	sc := client.NewStandaloneClient(a.Vault, clientKey, a.logf())
	sc.SSHIdentityFile = a.SSHIdentityFile
	return sc
}

// RunBridge starts the unified single-process daemon:
// 1. Starts InboundGateway (*tailcat.Server) in the background to accept peer connections (port <localPort> + SSH port 22 + TAILCAT_SERVE_PORTS);
// 2. Runs OutboundMultiplexer on stdin/stdout to multiplex outbound peer connections in-memory;
// 3. Automatically terminates when stdin closes (parent process exit) or on SIGINT/SIGTERM.
func (a *BridgeApp) RunBridge(ctx context.Context, localPort uint16) error {
	if localPort == BridgeEndpointPort {
		return fmt.Errorf("legacy app port conflicts with bridge endpoint port %d", BridgeEndpointPort)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	gateway, err := a.startTransportGateway()
	if err != nil {
		return err
	}
	if gateway != nil {
		defer gateway.Close()
	}
	relay, err := a.startPortRelay()
	if err != nil {
		return err
	}
	if relay != nil {
		defer relay.Close()
	}
	nodeID := strings.TrimSpace(os.Getenv("MESH_NODE_ID"))
	if nodeID == "" {
		if host, err := os.Hostname(); err == nil {
			nodeID = strings.TrimSpace(host)
		}
	}
	registry := NewAppRegistry(
		nodeID,
		parseIntArg(os.Getenv("TAILCAT_TASK_QUEUE_MAX"), DefaultTaskQueueMax),
		time.Duration(parseIntArg(os.Getenv("TAILCAT_TASK_QUEUE_TTL_SECONDS"), int(DefaultTaskQueueTTL/time.Second)))*time.Second,
		a.logf(),
	)
	registry.taskTimeout = time.Duration(parseIntArg(os.Getenv("TAILCAT_TASK_TIMEOUT_SECONDS"), int(DefaultTaskTimeout/time.Second))) * time.Second
	endpoint := NewBridgeEndpoint(os.Getenv("MESH_SHARED_TOKEN"), registry, a.logf())

	inbound := NewInboundGateway(a.Vault, a.ServerKeyPath, localPort, a.AddrFile, a.logf())
	inbound.Endpoint = endpoint
	if a.ServePortsSpec != "" {
		inbound.ServePortsSpec = a.ServePortsSpec
	}
	if a.SSHMode != "" {
		inbound.SSHMode = a.SSHMode
	}
	if a.SSHAuthorizedKeysSpec != "" {
		inbound.SSHAuthorizedKeysSpec = a.SSHAuthorizedKeysSpec
	}
	if a.AllowedClientsSpec != "" {
		inbound.AllowedClientsSpec = a.AllowedClientsSpec
	}
	go func() {
		backoff := 2 * time.Second
		const maxBackoff = 15 * time.Second
		for attempt := 1; ; attempt++ {
			addr, err := inbound.Start(ctx)
			if err == nil {
				fmt.Fprintf(os.Stderr, "# 🐈 MeshBridge unified server listening on port %d (ssh=%s): %s\n", localPort, normalizeSSHMode(inbound.SSHMode), addr)
				return
			}
			if ctx.Err() != nil {
				return
			}
			fmt.Fprintf(os.Stderr, "[MeshBridge] inbound server start error (attempt %d, retrying in %s): %v\n", attempt, backoff, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}()
	defer inbound.Close()

	clientPriv, err := a.Vault.LoadClientKey(a.ClientKeyPath)
	if err != nil {
		return fmt.Errorf("load client key: %w", err)
	}

	mux := NewOutboundMultiplexer(a.Vault, clientPriv, os.Stdout, a.logf())
	defer mux.CloseAll()

	if a.ControlPort > 0 {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", a.ControlPort))
		if err != nil {
			return fmt.Errorf("control listener: %w", err)
		}
		defer ln.Close()
		go ServeControlWithApp(ln, a.Vault, clientPriv, registry, a.logf())
		a.logf()("mesh: control socket listening on 127.0.0.1:%d", a.ControlPort)
	}

	done := make(chan struct{})
	if a.ControlPort == 0 {
		go func() {
			mux.ServeStdio(os.Stdin)
			close(done)
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	var gatewayErrors <-chan error
	if gateway != nil {
		gatewayErrors = gateway.errors
	}
	var relayErrors <-chan error
	if relay != nil {
		relayErrors = relay.errors
	}

	select {
	case <-gatewayErrors:
		return fmt.Errorf("transport gateway listener stopped")
	case <-relayErrors:
		return fmt.Errorf("port relay listener stopped")
	case <-done:
		return nil
	case <-sigCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func parseIntArg(raw string, defaultVal int) int {
	s := strings.TrimSpace(raw)
	if s == "" {
		return defaultVal
	}
	v, err := strconv.Atoi(s)
	if err != nil || v <= 0 {
		return defaultVal
	}
	return v
}
