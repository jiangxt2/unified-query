// Package dorisendpoints parses the Doris FE addresses shared by configuration
// validation and the metadata connection factory.
package dorisendpoints

import (
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"unicode"
)

// Parse returns TCP addresses in configuration order. An omitted port uses
// defaultPort; zero selects Doris's standard SQL port.
func Parse(value string, defaultPort int) ([]string, error) {
	if defaultPort == 0 {
		defaultPort = 9030
	}
	if defaultPort < 1 || defaultPort > 65535 {
		return nil, fmt.Errorf("Doris port must be between 1 and 65535")
	}
	parts := strings.Split(value, ",")
	addresses := make([]string, 0, len(parts))
	for index, part := range parts {
		address, err := parseEndpoint(strings.TrimSpace(part), defaultPort)
		if err != nil {
			// Do not echo a malformed value that might contain credentials.
			return nil, fmt.Errorf("Doris FE endpoint %d: %w", index+1, err)
		}
		addresses = append(addresses, address)
	}
	return addresses, nil
}

func parseEndpoint(value string, defaultPort int) (string, error) {
	if value == "" || strings.ContainsAny(value, "/\\@?#") ||
		strings.IndexFunc(value, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", fmt.Errorf("expected a host or host:port without URL or credentials")
	}
	host, port := value, strconv.Itoa(defaultPort)
	switch {
	case strings.HasPrefix(value, "["):
		end := strings.IndexByte(value, ']')
		if end < 0 {
			return "", fmt.Errorf("invalid bracketed IPv6 address")
		}
		host = value[1:end]
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.Is6() {
			return "", fmt.Errorf("brackets require an IPv6 address")
		}
		if rest := value[end+1:]; rest != "" {
			if !strings.HasPrefix(rest, ":") {
				return "", fmt.Errorf("invalid bracketed IPv6 port")
			}
			port = rest[1:]
		}
	case strings.Count(value, ":") > 1:
		ip, err := netip.ParseAddr(value)
		if err != nil || !ip.Is6() {
			return "", fmt.Errorf("invalid IPv6 address; use [IPv6]:port for an explicit port")
		}
	case strings.Contains(value, ":"):
		host, port, _ = strings.Cut(value, ":")
	}
	if host == "" || strings.ContainsAny(host, "[]") {
		return "", fmt.Errorf("host must not be empty or contain unmatched brackets")
	}
	if !strings.Contains(host, ":") && strings.IndexFunc(host, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-')
	}) >= 0 {
		return "", fmt.Errorf("host must be a hostname or IP address")
	}
	if port == "" || strings.IndexFunc(port, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return "", fmt.Errorf("port must be between 1 and 65535")
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return "", fmt.Errorf("port must be between 1 and 65535")
	}
	return net.JoinHostPort(host, strconv.Itoa(number)), nil
}
