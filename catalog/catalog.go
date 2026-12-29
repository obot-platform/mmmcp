// Package catalog compiles immutable composite feature snapshots and routes.
package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/toolsearch"
)

// Catalog is an immutable, sorted composite feature snapshot.
type Catalog struct {
	pendingAuthorization []string

	id                string
	serverInfo        *mcp.Implementation
	tools             []*mcp.Tool
	visibleTools      []*mcp.Tool
	toolSearch        bool
	prompts           []*mcp.Prompt
	resources         []*mcp.Resource
	resourceTemplates []*mcp.ResourceTemplate
	toolRoutes        map[string]ToolRoute
	searchIndex       *toolsearch.Index
	promptRoutes      map[string]PromptRoute
	resourceRoutes    map[string]ResourceRoute
	templateRoutes    []ResourceTemplateRoute

	// discovered is what discovery returned for each component of the compiled configuration, in its order. It is
	// set only on a ready catalog, and never mutated.
	discovered []*component.Features
}

// ServerInfo returns the single component's MCP implementation metadata.
func (c *Catalog) ServerInfo() *mcp.Implementation {
	if c == nil || c.serverInfo == nil {
		return nil
	}
	return &mcp.Implementation{Name: c.serverInfo.Name, Version: c.serverInfo.Version}
}

// Tools returns a copy of the sorted tool slice.
func (c *Catalog) Tools() []*mcp.Tool { return slices.Clone(c.tools) }

// Prompts returns a copy of the sorted prompt slice.
func (c *Catalog) Prompts() []*mcp.Prompt { return slices.Clone(c.prompts) }

// Resources returns a copy of the sorted resource slice.
func (c *Catalog) Resources() []*mcp.Resource { return slices.Clone(c.resources) }

// ResourceTemplates returns a copy of the sorted resource-template slice.
func (c *Catalog) ResourceTemplates() []*mcp.ResourceTemplate {
	return slices.Clone(c.resourceTemplates)
}

// RouteTool resolves a callable downstream tool name.
func (c *Catalog) RouteTool(name string) (ToolRoute, bool) {
	if c.toolSearch {
		return ToolRoute{}, false
	}
	route, ok := c.toolRoutes[name]
	return route, ok
}

// RoutePrompt resolves an exposed prompt name.
func (c *Catalog) RoutePrompt(name string) (PromptRoute, bool) {
	route, ok := c.promptRoutes[name]
	return route, ok
}

// RouteResource resolves an exposed resource URI, including template expansions
// and unambiguous original component URIs.
func (c *Catalog) RouteResource(uri string) (ResourceRoute, bool) {
	if route, ok := c.resourceRoutes[uri]; ok {
		return route, true
	}
	for _, route := range c.templateRoutes {
		if original, ok := route.toOriginal(uri); ok {
			return ResourceRoute{Component: route.Component, Prefix: route.Prefix, OriginalURI: original}, true
		}
	}
	var (
		matched ResourceRoute
		count   int
	)
	for _, route := range c.resourceRoutes {
		if route.OriginalURI == uri {
			matched = route
			count++
		}
	}
	if count == 1 {
		return matched, true
	}
	if count > 1 {
		return ResourceRoute{}, false
	}
	var (
		matchedTemplate ResourceTemplateRoute
		templateCount   int
	)
	for _, route := range c.templateRoutes {
		if route.original.Match(uri) != nil {
			matchedTemplate = route
			templateCount++
		}
	}
	if templateCount == 1 {
		return ResourceRoute{Component: matchedTemplate.Component, Prefix: matchedTemplate.Prefix, OriginalURI: uri}, true
	}
	return ResourceRoute{}, false
}

func newCatalog(c *Catalog) (*Catalog, error) {
	sort.Slice(c.tools, func(i, j int) bool { return c.tools[i].Name < c.tools[j].Name })

	sort.Slice(c.visibleTools, func(i, j int) bool { return c.visibleTools[i].Name < c.visibleTools[j].Name })

	sort.Slice(c.prompts, func(i, j int) bool { return c.prompts[i].Name < c.prompts[j].Name })
	sort.Slice(c.resources, func(i, j int) bool { return c.resources[i].URI < c.resources[j].URI })
	sort.Slice(c.resourceTemplates, func(i, j int) bool {
		return c.resourceTemplates[i].URITemplate < c.resourceTemplates[j].URITemplate
	})
	toolProtocols := make(map[string]string, len(c.toolRoutes))
	for name, route := range c.toolRoutes {
		toolProtocols[name] = route.ProtocolVersion
	}
	snapshot, err := json.Marshal(struct {
		ToolProtocols     map[string]string       `json:"toolProtocols"`
		ToolSearch        bool                    `json:"toolSearch"`
		Tools             []*mcp.Tool             `json:"tools"`
		VisibleTools      []*mcp.Tool             `json:"visibleTools"`
		Prompts           []*mcp.Prompt           `json:"prompts"`
		Resources         []*mcp.Resource         `json:"resources"`
		ResourceTemplates []*mcp.ResourceTemplate `json:"resourceTemplates"`
	}{toolProtocols, c.toolSearch, c.tools, c.visibleTools, c.prompts, c.resources, c.resourceTemplates})
	if err != nil {
		return nil, fmt.Errorf("catalog snapshot: %w", err)
	}
	sum := sha256.Sum256(snapshot)
	c.id = hex.EncodeToString(sum[:16])
	return c, nil
}

func toolNames(values []*mcp.Tool) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = value.Name
	}
	return result
}

func promptNames(values []*mcp.Prompt) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = value.Name
	}
	return result
}

func resourceURIs(values []*mcp.Resource) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = value.URI
	}
	return result
}

func templateURIs(values []*mcp.ResourceTemplate) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = value.URITemplate
	}
	return result
}
