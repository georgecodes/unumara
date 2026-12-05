// Package assets holds the files baked into the binary: the web client and the
// OpenAPI document.
//
// Embedding them is what keeps a node a single file to copy onto a machine —
// no build step, no asset directory to deploy alongside it, and no CDN for the
// browser to reach for.
package assets

import (
	"embed"
	"io/fs"
)

//go:embed web
var webFiles embed.FS

//go:embed openapi.yaml
var spec []byte

// Web returns the web client's file system, rooted at the document root.
func Web() fs.FS {
	sub, err := fs.Sub(webFiles, "web")
	if err != nil {
		// Only reachable if the embed directive above is broken, which is a
		// build-time mistake rather than a runtime condition.
		panic(err)
	}
	return sub
}

// Spec returns the embedded OpenAPI document.
func Spec() []byte { return spec }
