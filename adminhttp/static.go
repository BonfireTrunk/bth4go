package adminhttp

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
)

var staticContentTypes = map[string]string{
	".html":  "text/html; charset=utf-8",
	".css":   "text/css; charset=utf-8",
	".js":    "text/javascript; charset=utf-8",
	".json":  "application/json; charset=utf-8",
	".svg":   "image/svg+xml",
	".png":   "image/png",
	".ico":   "image/x-icon",
	".woff2": "font/woff2",
	".map":   "application/json; charset=utf-8",
}

type staticResource struct {
	body        []byte
	contentType string
	etag        string
}

func (r *staticResource) isHTML() bool {
	return strings.HasPrefix(r.contentType, "text/html")
}

// matches performs RFC 9110 weak ETag comparison against one or more If-None-Match headers.
func (r *staticResource) matches(ifNoneMatchHeaders []string) bool {
	target := strings.TrimPrefix(r.etag, "W/")
	for _, header := range ifNoneMatchHeaders {
		for candidate := range strings.SplitSeq(header, ",") {
			tag := strings.TrimSpace(candidate)
			tag = strings.TrimPrefix(tag, "W/")
			if tag == "*" || tag == target {
				return true
			}
		}
	}
	return false
}

// staticFiles serves static dashboard assets from an fs.FS or an os.Root-confined directory,
// falling back to index.html for extensionless SPA routes while blocking path traversal and
// out-of-root symlinks.
type staticFiles struct {
	fsys fs.FS
	root *os.Root
}

func newStaticFilesFromFS(fsys fs.FS) *staticFiles {
	return &staticFiles{fsys: fsys}
}

func newStaticFilesFromDir(dir string) (*staticFiles, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("static directory is not readable: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("static path is not a directory: %s", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open static root: %w", err)
	}
	return &staticFiles{fsys: root.FS(), root: root}, nil
}

func (s *staticFiles) close() error {
	if s == nil || s.root == nil {
		return nil
	}
	return s.root.Close()
}

func (s *staticFiles) find(requestPath string) (*staticResource, error) {
	if strings.ContainsRune(requestPath, '\x00') || strings.ContainsRune(requestPath, '\\') {
		return nil, nil
	}
	rel := strings.TrimPrefix(requestPath, "/")
	if hasDotSegment(rel) {
		return nil, nil
	}

	var name string
	var body []byte
	if rel != "" && fs.ValidPath(rel) {
		if b, ok := s.readRegularFile(rel); ok {
			name = rel
			body = b
		}
	}
	if body == nil && (rel == "" || !hasExtension(rel)) {
		if b, ok := s.readRegularFile("index.html"); ok {
			name = "index.html"
			body = b
		}
	}
	if body == nil {
		return nil, nil
	}
	return &staticResource{
		body:        body,
		contentType: staticContentType(name),
		etag:        computeETag(body),
	}, nil
}

func (s *staticFiles) readRegularFile(rel string) ([]byte, bool) {
	f, err := s.fsys.Open(rel)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.IsDir() || !info.Mode().IsRegular() {
		return nil, false
	}
	body, err := io.ReadAll(f)
	if err != nil {
		return nil, false
	}
	return body, true
}

func hasDotSegment(rel string) bool {
	if rel == "" {
		return false
	}
	for seg := range strings.SplitSeq(rel, "/") {
		if seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

func hasExtension(rel string) bool {
	base := path.Base(rel)
	return strings.IndexByte(base, '.') > 0
}

func staticContentType(name string) string {
	ext := strings.ToLower(path.Ext(name))
	if ct, ok := staticContentTypes[ext]; ok {
		return ct
	}
	return "application/octet-stream"
}

func computeETag(body []byte) string {
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}
