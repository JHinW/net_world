// mesh_probe is a disposable integration-test node. It has no SSH endpoint and
// exposes only a loopback test service. Never use its ephemeral address in production.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tailscale/tailcat"
	"tailscale.com/types/logger"
	"tailscale.com/wgengine/filter"
)

func main() {
	port := flag.Int("port", 19110, "loopback test service port")
	mapURL := flag.String("derpmap-url", tailcat.DefaultDERPMapURL, "DERP map URL")
	addrFile := flag.String("addr-file", "", "write the ephemeral test address to this file")
	flag.Parse()
	if *port < 1 || *port > 65535 || *addrFile == "" {
		fmt.Fprintln(os.Stderr, "valid --port and --addr-file required")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	pk := tailcat.NewPrivateKey()
	pk.Public.RegionID = -1
	err := pk.Public.Expand(ctx, tailcat.ExpandForServer, tailcat.DERPMapURL(*mapURL))
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "DERP map:", err)
		os.Exit(1)
	}
	if len(pk.Public.Region) == 0 {
		fmt.Fprintln(os.Stderr, "no DERP region")
		os.Exit(1)
	}
	reg := pk.Public.Region[0]
	srv := &tailcat.Server{Key: pk.Private, PresharedKey: pk.Public.PresharedKey, Region: reg, Logf: logger.Discard, ServedTCPPorts: []filter.PortRange{{First: uint16(*port), Last: uint16(*port)}}}
	srv.OnTCP = func(p uint16) func(net.Conn) {
		if int(p) != *port {
			return nil
		}
		return func(remote net.Conn) {
			local, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", *port), 3*time.Second)
			if err != nil {
				_ = remote.Close()
				return
			}
			tailcat.ProxyConns(remote, local)
		}
	}
	if err := srv.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "tailcat:", err)
		os.Exit(1)
	}
	defer srv.Close()
	ci := tailcat.ConnInfo{ServerPublic: pk.Public.ServerPublic, ServerDiscoPublic: pk.Public.ServerDiscoPublic, PresharedKey: pk.Public.PresharedKey, Region: pk.Public.Region}
	if err := os.WriteFile(*addrFile, []byte(ci.Addr()), 0600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("Disposable integration node ready; address written to test artifact.")
	wait, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case <-wait.Done():
	case <-time.After(15 * time.Minute):
	}
}
