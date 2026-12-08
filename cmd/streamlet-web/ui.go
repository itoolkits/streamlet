package main

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"fmt"
	"strings"
)

// The console is three plain files under ui/ that are stitched into one document
// at startup: a self-contained page means no extra routes, no asset that has to
// be reachable without the bearer token, and nothing to keep in sync between a
// markup file and a script file.
//
//go:embed ui/index.html ui/app.css ui/app.js
var uiFiles embed.FS

const (
	cssSlot = "/*__APP_CSS__*/"
	jsSlot  = "/*__APP_JS__*/"
)

var indexHTML, indexCSP = buildIndex()

// buildIndex returns the page and the Content-Security-Policy that pins its two
// inline blocks. The hashes replace 'unsafe-inline': the document is assembled
// once, here, so the exact bytes the browser will hash are known before the
// first request, and an injected <script> or <style> does not run even if
// escaping somewhere in the app were to fail.
//
// The page is served as is rather than through html/template: that parser strips
// comments out of script and style blocks, which would change the bytes after
// the hashes were taken and leave the browser refusing both blocks. Nothing in
// the page is dynamic, so there is nothing for a template to escape.
func buildIndex() (string, string) {
	shell, err := uiFiles.ReadFile("ui/index.html")
	if err != nil {
		panic("streamlet web: reading ui/index.html: " + err.Error())
	}
	css, err := uiFiles.ReadFile("ui/app.css")
	if err != nil {
		panic("streamlet web: reading ui/app.css: " + err.Error())
	}
	js, err := uiFiles.ReadFile("ui/app.js")
	if err != nil {
		panic("streamlet web: reading ui/app.js: " + err.Error())
	}
	page := string(shell)
	if strings.Count(page, cssSlot) != 1 || strings.Count(page, jsSlot) != 1 {
		panic("streamlet web: ui/index.html must contain each inline slot exactly once")
	}
	// An inline block ends at the first "</style" / "</script", and a script
	// containing "<!--" can be read as an HTML comment by the parser. Neither may
	// appear in the assets, or the page would be cut in the middle of a block.
	if bytes.Contains(bytes.ToLower(css), []byte("</style")) {
		panic("streamlet web: ui/app.css contains a closing style tag")
	}
	lowered := bytes.ToLower(js)
	if bytes.Contains(lowered, []byte("</script")) || bytes.Contains(lowered, []byte("<!--")) {
		panic("streamlet web: ui/app.js contains a sequence that ends or escapes the script block")
	}
	page = strings.Replace(page, cssSlot, string(css), 1)
	page = strings.Replace(page, jsSlot, string(js), 1)
	policy := fmt.Sprintf(
		"default-src 'self'; script-src 'sha256-%s'; style-src 'sha256-%s'; connect-src 'self'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
		inlineHash(js), inlineHash(css),
	)
	return page, policy
}

func inlineHash(content []byte) string {
	sum := sha256.Sum256(content)
	return base64.StdEncoding.EncodeToString(sum[:])
}
