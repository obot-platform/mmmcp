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

func TestRewritePreservesExternalResourceLinksWhileRewritingRegisteredResources(t *testing.T) {
	compiled, err := catalog.Compile(t.Context(), &config.Config{Servers: []config.Server{
		{Name: "media", URL: "https://media.invalid"},
		{Name: "other", URL: "https://other.invalid"},
	}}, featureDiscoverer{features: map[string]*component.Features{
		"media": {
			Resources: []*mcp.Resource{
				{URI: "https://mcp.internal/registered", Name: "registered"},
				{URI: "skill://media/SKILL.md", Name: "skill"},
			},
		},
		"other": {},
	}})
	if err != nil {
		t.Fatal(err)
	}

	result := compiled.RewriteCallToolResult("media", &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.ResourceLink{URI: "https://cdn.example.invalid/image.png", Name: "external-https"},
			&mcp.ResourceLink{URI: "http://cdn.example.invalid/preview.jpg", Name: "external-http"},
			&mcp.ResourceLink{URI: "data:image/png;base64,AAAA", Name: "external-data"},
			&mcp.ResourceLink{URI: "https://mcp.internal/registered", Name: "registered"},
			&mcp.ResourceLink{URI: "skill://media/SKILL.md", Name: "skill"},
			&mcp.ResourceLink{URI: "skill://media/dynamic.md", Name: "dynamic-skill"},
		},
	})

	wants := []string{
		"https://cdn.example.invalid/image.png",
		"http://cdn.example.invalid/preview.jpg",
		"data:image/png;base64,AAAA",
		"mmmcp+media:https://mcp.internal/registered",
		"skill://media/media/SKILL.md",
		"skill://media/media/dynamic.md",
	}
	for i, want := range wants {
		got := result.Content[i].(*mcp.ResourceLink).URI
		if got != want {
			t.Fatalf("content[%d].URI = %q, want %q", i, got, want)
		}
	}
}
