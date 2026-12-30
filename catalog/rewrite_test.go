package catalog_test

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/catalog"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

func TestRewriteClonesTypedResourceFieldsWithoutTraversingStructuredJSON(t *testing.T) {
	compiled, err := catalog.Compile(t.Context(), &config.Config{Servers: []config.Server{{Name: "files", URL: "https://example.invalid"}}}, featureDiscoverer{features: map[string]*component.Features{"files": {
		Resources:         []*mcp.Resource{{URI: "file:///known", Name: "known"}},
		ResourceTemplates: []*mcp.ResourceTemplate{{URITemplate: "file:///{path}", Name: "files"}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	originalLink := &mcp.ResourceLink{URI: "file:///known", Name: "known"}
	originalEmbedded := &mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///dynamic.txt", Text: "data"}}
	structured := map[string]any{"uri": "file:///known"}
	original := &mcp.CallToolResult{Content: []mcp.Content{originalLink, originalEmbedded}, StructuredContent: structured}

	rewritten := compiled.RewriteCallToolResult("files", original)
	if rewritten == original || rewritten.Content[0] == originalLink || rewritten.Content[1] == originalEmbedded {
		t.Fatal("result or typed content was not cloned")
	}
	if got := rewritten.Content[0].(*mcp.ResourceLink).URI; got != "mmmcp+files:file:///known" {
		t.Fatalf("link URI = %q", got)
	}
	if got := rewritten.Content[1].(*mcp.EmbeddedResource).Resource.URI; got != "mmmcp+files:file:///dynamic.txt" {
		t.Fatalf("embedded URI = %q", got)
	}
	if originalLink.URI != "file:///known" || originalEmbedded.Resource.URI != "file:///dynamic.txt" {
		t.Fatal("original content was mutated")
	}
	if rewritten.StructuredContent.(map[string]any)["uri"] != "file:///known" {
		t.Fatal("structured content was traversed")
	}

	readOriginal := &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "file:///known", Text: "data"}}}
	readRewritten := compiled.RewriteReadResourceResult("files", readOriginal)
	if readRewritten.Contents[0].URI != "mmmcp+files:file:///known" || readOriginal.Contents[0].URI != "file:///known" {
		t.Fatalf("read rewrite = %+v, original = %+v", readRewritten, readOriginal)
	}
}

func TestRewritePreservesExternalLinksButNamespacesComponentResources(t *testing.T) {
	compiled, err := catalog.Compile(t.Context(), &config.Config{Servers: []config.Server{
		{Name: "media", URL: "https://media.invalid"},
		{Name: "other", URL: "https://other.invalid"},
	}}, featureDiscoverer{features: map[string]*component.Features{
		"media": {
			Resources:         []*mcp.Resource{{URI: "https://mcp.internal/registered", Name: "registered"}},
			ResourceTemplates: []*mcp.ResourceTemplate{{URITemplate: "https://mcp.internal/items/{id}", Name: "items"}},
		},
		"other": {},
	}})
	if err != nil {
		t.Fatal(err)
	}

	for original, want := range map[string]string{
		"https://cdn.example.invalid/image.png": "https://cdn.example.invalid/image.png",
		"HTTP://cdn.example.invalid/a.jpg":      "HTTP://cdn.example.invalid/a.jpg",
		"data:image/png;base64,AAAA":            "data:image/png;base64,AAAA",
		"https://cdn.example.invalid/%zz":       "https://cdn.example.invalid/%zz",
		"https://mcp.internal/registered":       "mmmcp+media:https://mcp.internal/registered",
		"https://mcp.internal/items/42":         "mmmcp+media:https://mcp.internal/items/42",
		"file:///dynamic.txt":                   "mmmcp+media:file:///dynamic.txt",
	} {
		result := compiled.RewriteCallToolResult("media", &mcp.CallToolResult{Content: []mcp.Content{
			&mcp.ResourceLink{URI: original, Name: "link"},
			&mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: original, Text: "data"}},
		}})
		if got := result.Content[0].(*mcp.ResourceLink).URI; got != want {
			t.Errorf("link %q = %q, want %q", original, got, want)
		}
		if got := result.Content[1].(*mcp.EmbeddedResource).Resource.URI; got != want {
			t.Errorf("embedded %q = %q, want %q", original, got, want)
		}
	}
}
