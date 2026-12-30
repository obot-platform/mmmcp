package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
	"github.com/obot-platform/mmmcp/namespace"
	"github.com/obot-platform/mmmcp/toolsearch"
	"github.com/yosida95/uritemplate/v3"
)

const (
	// maxParallelCommandDiscoveries bounds simultaneous discoveries of command
	// components, each of which starts a child process.
	maxParallelCommandDiscoveries = 8
	// maxParallelURLDiscoveries bounds simultaneous discoveries of URL components,
	// which cost only a network connection. URL components do not queue behind
	// command components: each kind has its own workers.
	maxParallelURLDiscoveries = 32

	// defaultDiscoveryTimeout bounds discovery of a component without a configured
	// timeout. Discovery can run detached from any caller, so without a bound a
	// component that never answers would hold its configuration, and every request
	// waiting on it, until Close.
	defaultDiscoveryTimeout = 30 * time.Second
)

type discoveryResult struct {
	features *component.Features
	pending  bool
	err      error
}

// compile discovers cfg. With deferAuthorization, qualifying OAuth challenges
// leave a catalog that exposes only the authorization tool.
func compile(ctx context.Context, cfg *config.Config, discoverer component.Discoverer, deferAuthorization bool) (*Catalog, error) {
	result := newCompileCatalog(cfg.ToolSearch)
	prefixes := make([]string, len(cfg.Servers))
	for i, server := range cfg.Servers {
		if len(cfg.Servers) <= 1 && server.Prefix == "" {
			continue
		}
		prefix, err := namespace.Prefix(server.Name, server.Prefix)
		if err != nil {
			return nil, fmt.Errorf("component %q: %w", server.Name, err)
		}
		prefixes[i] = prefix
	}

	discovered, err := discoverComponents(ctx, cfg.Servers, prefixes, discoverer, deferAuthorization)
	if err != nil {
		return nil, err
	}
	if len(discovered) == 1 && discovered[0].features.ServerInfo != nil {
		result.serverInfo = &mcp.Implementation{
			Name:    discovered[0].features.ServerInfo.Name,
			Version: discovered[0].features.ServerInfo.Version,
		}
	}
	templateOwners := make(map[string]string)
	for i, server := range cfg.Servers {
		if err := compileComponent(result, templateOwners, server, prefixes[i], discovered[i].features); err != nil {
			return nil, err
		}
	}
	if cfg.DeferAuthorization {
		if _, exists := result.toolRoutes[AuthorizationToolName]; exists {
			return nil, fmt.Errorf("tool name %q is reserved for authorization", AuthorizationToolName)
		}
	}
	var pending []string
	for i, server := range cfg.Servers {
		if discovered[i].pending {
			pending = append(pending, server.Name)
		}
	}
	if len(pending) > 0 {
		// Ready components stay hidden until every component is authorized.
		pendingCatalog := newCompileCatalog(false)
		pendingCatalog.serverInfo = result.serverInfo
		pendingCatalog.pendingAuthorization = pending
		pendingCatalog.tools = []*mcp.Tool{authorizationTool()}
		pendingCatalog.visibleTools = pendingCatalog.tools
		return newCatalog(pendingCatalog)
	}
	result.discovered = make([]*component.Features, len(discovered))
	var sections []string
	for i, item := range discovered {
		result.discovered[i] = item.features
		text := item.features.Instructions
		if text == "" {
			continue
		}
		if len(discovered) > 1 {
			text = "## " + cfg.Servers[i].Name + "\n" + text
		}
		sections = append(sections, text)
	}
	result.instructions = strings.Join(sections, "\n\n")
	compiled, err := newCatalog(result)
	if err != nil || !cfg.ToolSearch {
		return compiled, err
	}
	compiled.searchIndex = toolsearch.New(compiled.searchDocuments())
	return compiled, nil
}

func newCompileCatalog(toolSearch bool) *Catalog {
	result := &Catalog{
		toolSearch: toolSearch,
		toolRoutes: make(map[string]ToolRoute), promptRoutes: make(map[string]PromptRoute),
		resourceRoutes: make(map[string]ResourceRoute),
	}
	if toolSearch {
		result.visibleTools = toolsearch.Definitions()
	}
	return result
}

func compileComponent(result *Catalog, templateOwners map[string]string, server config.Server, prefix string, features *component.Features) error {
	if err := compileTools(result, server, prefix, features.Tools, features.ProtocolVersion); err != nil {
		return err
	}
	if err := compilePrompts(result, server, prefix, features.Prompts); err != nil {
		return err
	}
	resources, templates := features.Resources, features.ResourceTemplates
	if server.DiscoveryMethod != "" && server.DiscoveryMethod != "resources" {
		// Tool and prompt results can contain resource links. Their configured URI
		// mappings do not require fetching the upstream resource inventory.
		for _, override := range server.Resources {
			if override.Enabled {
				resources = append(resources, &mcp.Resource{URI: override.URI})
			}
		}

		for _, override := range server.ResourceTemplates {
			if override.Enabled {
				templates = append(templates, &mcp.ResourceTemplate{URITemplate: override.URITemplate})
			}
		}
	}

	if err := compileResources(result, server, prefix, resources); err != nil {
		return err
	}
	return compileTemplates(result, templateOwners, server, prefix, templates)
}

func validateComponent(server config.Server, prefix string, features *component.Features) error {
	return compileComponent(newCompileCatalog(false), make(map[string]string), server, prefix, features)
}

func discoverComponents(ctx context.Context, servers []config.Server, prefixes []string, discoverer component.Discoverer, deferAuthorization bool) ([]discoveryResult, error) {
	results := make([]discoveryResult, len(servers))
	if len(servers) == 0 {
		return results, nil
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var commands, urls []int
	for i, server := range servers {
		if server.Command != "" {
			commands = append(commands, i)
		} else {
			urls = append(urls, i)
		}
	}

	var workers sync.WaitGroup
	startWorkers := func(queue []int, limit int) {
		var (
			nextMu sync.Mutex
			next   int
		)
		for range min(len(queue), limit) {
			workers.Go(func() {
				for {
					nextMu.Lock()
					if ctx.Err() != nil || next >= len(queue) {
						nextMu.Unlock()

						return
					}

					i := queue[next]
					next++
					nextMu.Unlock()

					features, err := discoverWithTimeout(ctx, discoverer, servers[i])
					if challenges := component.AuthorizationErrors(err); len(challenges) > 0 {
						captured := make([]error, 0, len(challenges))

						for _, challenge := range challenges {
							clone := *challenge
							clone.Component = servers[i].Name
							clone.URL = servers[i].URL
							captured = append(captured, &clone)
						}

						results[i] = discoveryResult{
							features: &component.Features{},
							pending:  true,
						}
						if !deferAuthorization {
							results[i].err = errors.Join(captured...)
						}

						// Authorization is request-local; finish every sibling, including queued workers.
						continue
					}

					if err == nil && features == nil {
						err = fmt.Errorf("component %q returned nil features", servers[i].Name)
					}

					if err == nil {
						err = validateComponent(servers[i], prefixes[i], features)
					}

					if err != nil {
						cancel(err)

						return
					}

					results[i].features = features
				}
			})
		}
	}
	startWorkers(commands, maxParallelCommandDiscoveries)
	startWorkers(urls, maxParallelURLDiscoveries)

	workers.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}

	var errs []error

	for _, result := range results {
		if result.err != nil {
			errs = append(errs, result.err)
		}
	}

	return results, errors.Join(errs...)
}

func compileTools(c *Catalog, server config.Server, prefix string, discovered []*mcp.Tool, protocolVersion string) error {
	if server.DisableTools {
		return nil
	}
	overrides, err := keyedOverrides(server.Name, "tool", server.Tools, func(v config.ToolOverride) string { return v.Name })
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, tool := range discovered {
		if tool == nil {
			return fmt.Errorf("component %q returned a nil tool", server.Name)
		}
		if seen[tool.Name] {
			return fmt.Errorf("component %q returned duplicate tool %q", server.Name, tool.Name)
		}
		seen[tool.Name] = true
		override, ok := overrides[tool.Name]
		if len(overrides) > 0 && (!ok || !override.Enabled) {
			continue
		}
		local := tool.Name
		if ok && override.OverrideName != "" {
			local = override.OverrideName
		}
		name, err := namespace.Tool(prefix, local)
		if err != nil {
			return fmt.Errorf("component %q: %w", server.Name, err)
		}
		if existing, ok := c.toolRoutes[name]; ok {
			return collision("tool name", name, existing.Component.Name, server.Name)
		}
		clone := *tool
		clone.Name = name
		if ok && override.OverrideDescription != "" {
			clone.Description = override.OverrideDescription
		}
		c.tools = append(c.tools, &clone)
		if !c.toolSearch {
			c.visibleTools = append(c.visibleTools, &clone)
		}
		c.toolRoutes[name] = ToolRoute{Component: server, Prefix: prefix, Tool: tool, ProtocolVersion: protocolVersion}
	}
	return nil
}

func compilePrompts(c *Catalog, server config.Server, prefix string, discovered []*mcp.Prompt) error {
	overrides, err := keyedOverrides(server.Name, "prompt", server.Prompts, func(v config.PromptOverride) string { return v.Name })
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, prompt := range discovered {
		if prompt == nil {
			return fmt.Errorf("component %q returned a nil prompt", server.Name)
		}
		if seen[prompt.Name] {
			return fmt.Errorf("component %q returned duplicate prompt %q", server.Name, prompt.Name)
		}
		seen[prompt.Name] = true
		override, ok := overrides[prompt.Name]
		if ok && !override.Enabled {
			continue
		}
		local := prompt.Name
		if ok && override.OverrideName != "" {
			local = override.OverrideName
		}
		name, err := namespace.Prompt(prefix, local)
		if err != nil {
			return fmt.Errorf("component %q: %w", server.Name, err)
		}
		if existing, ok := c.promptRoutes[name]; ok {
			return collision("prompt name", name, existing.Component.Name, server.Name)
		}
		clone := *prompt
		clone.Name = name
		if ok && override.OverrideDescription != "" {
			clone.Description = override.OverrideDescription
		}
		c.prompts = append(c.prompts, &clone)
		c.promptRoutes[name] = PromptRoute{Component: server, Prefix: prefix, OriginalName: prompt.Name}
	}
	return nil
}

func compileResources(c *Catalog, server config.Server, prefix string, discovered []*mcp.Resource) error {
	overrides, err := keyedOverrides(server.Name, "resource", server.Resources, func(v config.ResourceOverride) string { return v.URI })
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, resource := range discovered {
		if resource == nil {
			return fmt.Errorf("component %q returned a nil resource", server.Name)
		}
		if seen[resource.URI] {
			return fmt.Errorf("component %q returned duplicate resource %q", server.Name, resource.URI)
		}
		seen[resource.URI] = true
		override, ok := overrides[resource.URI]
		if ok && !override.Enabled {
			continue
		}
		localURI := resource.URI
		if ok && override.OverrideURI != "" {
			localURI = override.OverrideURI
		}
		uri, err := namespace.Resource(prefix, localURI)
		if err != nil {
			return fmt.Errorf("component %q: %w", server.Name, err)
		}
		if existing, ok := c.resourceRoutes[uri]; ok {
			return collision("resource URI", uri, existing.Component.Name, server.Name)
		}
		clone := *resource
		clone.URI = uri
		if ok && override.OverrideName != "" {
			clone.Name = override.OverrideName
		}
		if ok && override.OverrideDescription != "" {
			clone.Description = override.OverrideDescription
		}
		c.resources = append(c.resources, &clone)
		c.resourceRoutes[uri] = ResourceRoute{Component: server, Prefix: prefix, OriginalURI: resource.URI, CompositeURI: uri}
	}
	return nil
}

func compileTemplates(c *Catalog, owners map[string]string, server config.Server, prefix string, discovered []*mcp.ResourceTemplate) error {
	overrides, err := keyedOverrides(server.Name, "resource template", server.ResourceTemplates, func(v config.ResourceTemplateOverride) string { return v.URITemplate })
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, template := range discovered {
		if template == nil {
			return fmt.Errorf("component %q returned a nil resource template", server.Name)
		}
		if seen[template.URITemplate] {
			return fmt.Errorf("component %q returned duplicate resource template %q", server.Name, template.URITemplate)
		}
		seen[template.URITemplate] = true
		override, ok := overrides[template.URITemplate]
		if ok && !override.Enabled {
			continue
		}
		localURI := template.URITemplate
		if ok && override.OverrideURITemplate != "" {
			localURI = override.OverrideURITemplate
		}
		uri, err := namespace.ResourceTemplate(prefix, localURI)
		if err != nil {
			return fmt.Errorf("component %q: %w", server.Name, err)
		}
		if existing, ok := owners[uri]; ok {
			return collision("resource template URI", uri, existing, server.Name)
		}
		clone := *template
		clone.URITemplate = uri
		if ok && override.OverrideName != "" {
			clone.Name = override.OverrideName
		}
		if ok && override.OverrideDescription != "" {
			clone.Description = override.OverrideDescription
		}
		exposed, _ := uritemplate.New(uri)
		original, _ := uritemplate.New(template.URITemplate)
		c.resourceTemplates = append(c.resourceTemplates, &clone)
		owners[uri] = server.Name
		c.templateRoutes = append(c.templateRoutes, ResourceTemplateRoute{Component: server, Prefix: prefix, OriginalTemplate: template.URITemplate, CompositeTemplate: uri, exposed: exposed, original: original})
	}
	return nil
}

func keyedOverrides[T any](componentName, family string, values []T, key func(T) string) (map[string]T, error) {
	result := make(map[string]T, len(values))
	for _, value := range values {
		identity := key(value)
		if _, ok := result[identity]; ok {
			return nil, fmt.Errorf("component %q has duplicate %s override %q", componentName, family, identity)
		}
		result[identity] = value
	}
	return result, nil
}

func collision(family, identity, first, second string) error {
	return fmt.Errorf("composite %s %q collides between components %q and %q", family, identity, first, second)
}

// discoverWithTimeout discovers one component under its configured timeout, or
// defaultDiscoveryTimeout when it has none. The clock starts when a worker takes
// the component, so time queued behind the concurrency limits does not count.
func discoverWithTimeout(ctx context.Context, discoverer component.Discoverer, server config.Server) (*component.Features, error) {
	timeout := server.Timeout
	if timeout <= 0 {
		timeout = defaultDiscoveryTimeout
	}
	discoveryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	features, err := discoverer.Discover(discoveryCtx, server)
	if err != nil && ctx.Err() == nil && errors.Is(discoveryCtx.Err(), context.DeadlineExceeded) {
		return nil, fmt.Errorf("component %q: discovery timed out after %s: %w", server.Name, timeout, err)
	}
	return features, err
}
