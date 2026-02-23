package firewall

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"strings"

	"github.com/chainguard-dev/clog"
	pb "github.com/imjasonh/crush/gen/crush/v1"
)

func isIPv4(s string) bool {
	ip := net.ParseIP(s)
	return ip != nil && ip.To4() != nil
}

func isIPv4CIDR(s string) bool {
	ip, _, err := net.ParseCIDR(s)
	return err == nil && ip.To4() != nil
}

// Apply configures iptables OUTPUT rules to enforce the given network policy.
// If iptables is not available, it logs a warning and returns nil.
func Apply(ctx context.Context, policy *pb.NetworkPolicy) error {
	log := clog.FromContext(ctx)

	if _, err := exec.LookPath("iptables"); err != nil {
		log.Warnf("iptables not found, skipping network policy")
		return nil
	}

	// Resolve hostnames and collect allowed IPv4 addresses/CIDRs.
	// IPv6 addresses are filtered out since iptables only handles IPv4;
	// we block all IPv6 OUTPUT separately via ip6tables.
	var dests []string
	for _, entry := range policy.Allow {
		if isIPv4CIDR(entry) {
			dests = append(dests, entry)
			continue
		}
		if isIPv4(entry) {
			dests = append(dests, entry)
			continue
		}
		if _, _, err := net.ParseCIDR(entry); err == nil {
			// IPv6 CIDR — skip for iptables.
			continue
		}
		if ip := net.ParseIP(entry); ip != nil {
			// IPv6 address — skip for iptables.
			continue
		}
		// Treat as hostname — resolve to IPs.
		addrs, err := net.LookupHost(entry)
		if err != nil {
			log.Warnf("resolving %q: %v", entry, err)
			continue
		}
		for _, addr := range addrs {
			if isIPv4(addr) {
				dests = append(dests, addr)
			}
		}
	}

	rules := [][]string{
		// Flush OUTPUT chain.
		{"-F", "OUTPUT"},
		// Allow loopback.
		{"-A", "OUTPUT", "-o", "lo", "-j", "ACCEPT"},
		// Allow established/related connections (keeps gRPC alive).
		{"-A", "OUTPUT", "-m", "state", "--state", "ESTABLISHED,RELATED", "-j", "ACCEPT"},
		// Allow DNS.
		{"-A", "OUTPUT", "-p", "udp", "--dport", "53", "-j", "ACCEPT"},
	}

	for _, d := range dests {
		rules = append(rules, []string{"-A", "OUTPUT", "-d", d, "-j", "ACCEPT"})
	}

	// Default drop.
	rules = append(rules, []string{"-P", "OUTPUT", "DROP"})

	for _, args := range rules {
		cmd := exec.CommandContext(ctx, "iptables", args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("iptables %s: %s: %w", strings.Join(args, " "), out, err)
		}
	}

	// Block all IPv6 OUTPUT if ip6tables is available.
	if _, err := exec.LookPath("ip6tables"); err == nil {
		for _, args := range [][]string{
			{"-F", "OUTPUT"},
			{"-A", "OUTPUT", "-o", "lo", "-j", "ACCEPT"},
			{"-A", "OUTPUT", "-m", "state", "--state", "ESTABLISHED,RELATED", "-j", "ACCEPT"},
			{"-P", "OUTPUT", "DROP"},
		} {
			cmd := exec.CommandContext(ctx, "ip6tables", args...)
			if out, err := cmd.CombinedOutput(); err != nil {
				log.Warnf("ip6tables %s: %s: %v", strings.Join(args, " "), out, err)
				break
			}
		}
	}

	log.Infof("network policy applied: %d destinations allowed", len(dests))
	return nil
}
