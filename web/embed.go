package web

import "embed"

// FS holds embedded static dashboard assets.
//
//go:embed index.html
var FS embed.FS
