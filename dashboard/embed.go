package dashboard

import (
	"embed"
	"io/fs"
)

//go:embed index.html config.js app.css api.js ui.js app.js pages/*.js vendor/*
var files embed.FS

// FS returns the embedded static operator dashboard filesystem.
func FS() fs.FS {
	return files
}
