package main

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"sync"

	"h12.io/socks"
)

var (
	transportOnce sync.Once
	sharedRT      http.RoundTripper
)

func elktailTransport() http.RoundTripper {
	transportOnce.Do(func() {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		tr.MaxIdleConnsPerHost = 8

		if socksProxy := os.Getenv("ELKTAILSOCKS"); socksProxy != "" {
			dial := socks.Dial(socksProxy)
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				return dial(network, addr)
			}
		}
		sharedRT = tr
	})
	return sharedRT
}
