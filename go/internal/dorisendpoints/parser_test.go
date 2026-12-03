package dorisendpoints

import (
	"reflect"
	"strings"
	"testing"
)

func TestParsePreservesOrderAndResolvesEndpointPorts(t *testing.T) {
	for _, test := range []struct {
		name string
		host string
		port int
		want []string
	}{
		{name: "single host", host: "fe-a", port: 9030, want: []string{"fe-a:9030"}},
		{name: "default SQL port", host: "fe-a", want: []string{"fe-a:9030"}},
		{name: "ordered mixed ports", host: " fe-a , 127.0.0.1:9031,fe-c ", port: 19030,
			want: []string{"fe-a:19030", "127.0.0.1:9031", "fe-c:19030"}},
		{name: "IPv6", host: "[::1]:9031,2001:db8::1,[::2]", port: 9030,
			want: []string{"[::1]:9031", "[2001:db8::1]:9030", "[::2]:9030"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := Parse(test.host, test.port)
			if err != nil || !reflect.DeepEqual(got, test.want) {
				t.Fatalf("got %v, %v; want %v", got, err, test.want)
			}
		})
	}
}

func TestParseRejectsMalformedEndpointsWithoutEchoingCredentials(t *testing.T) {
	for _, host := range []string{
		"", "fe-a,", "fe-a,,fe-b", ":9030", "fe-a:", "fe-a:0", "fe-a:65536",
		"fe-a:+9030", "fe-a:sql", "fe a", "[::1", "[fe-a]:9030", "[::1]tail",
		"[::1]:", "fe-a:9030:extra", "fe-a,https://secret-value@fe-b/path",
		"fe-a,password=secret-value", "fe-a,fe-\u00e9",
	} {
		t.Run(host, func(t *testing.T) {
			_, err := Parse(host, 9030)
			if err == nil || strings.Contains(err.Error(), "secret-value") {
				t.Fatalf("expected a safe configuration error, got %v", err)
			}
		})
	}
	for _, port := range []int{-1, 65536} {
		if _, err := Parse("fe-a", port); err == nil {
			t.Fatalf("invalid default port %d was accepted", port)
		}
	}
}
