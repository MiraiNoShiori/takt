package web

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var distAssets embed.FS

// DistFS returns the embedded production frontend assets rooted at dist/.
func DistFS() (fs.FS, error) {
	return fs.Sub(distAssets, "dist")
}
