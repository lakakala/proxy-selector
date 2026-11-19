//go:build !with_utls

package main

// REALITY needs the uTLS-enabled sing-box build.
const _ int = "build proxy-selector with -tags with_utls"
