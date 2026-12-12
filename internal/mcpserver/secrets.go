package mcpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"

	"github.com/attisvalentin/supacraft/internal/envref"
	"github.com/attisvalentin/supacraft/internal/project"
	"github.com/attisvalentin/supacraft/internal/remote"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// lookupEnv resolves a variable the MCP server needs (SUPACRAFT_SERVER,
// SUPACRAFT_ADMIN_SECRET) from the project's .env, with the process
// environment taking precedence — the same precedence Project.Env applies.
func lookupEnv(p *project.Project, name string) string {
	if p != nil {
		if v := p.Env()[name]; v != "" {
			return v
		}
	}
	return os.Getenv(name)
}

// mcpSecretsStatus mirrors handler.SecretsStatusFor's JSON response.
type mcpSecretsStatus struct {
	Tenant     string   `json:"tenant"`
	Set        []string `json:"set"`
	Referenced []string `json:"referenced"`
	Missing    []string `json:"missing"`
	Deployed   bool     `json:"deployed"`
}

// checkSecrets reports the "${NAME}" references in the project and which
// secret names are currently configured. With SUPACRAFT_SERVER set it asks
// the central server for the tenant's secret status; otherwise it inspects
// the local .env/process environment. Names only — values are never returned
// and the agent is directed to the CLI that sets them.
func (s *server) checkSecrets(ctx context.Context) (*mcp.CallToolResult, any, error) {
	p, err := project.Load(s.opts.Dir)
	if err != nil {
		return nil, nil, err
	}
	id := p.TenantID()

	if srv := lookupEnv(p, "SUPACRAFT_SERVER"); srv != "" {
		c, err := remote.New(srv, lookupEnv(p, "SUPACRAFT_ADMIN_SECRET"))
		if err != nil {
			return nil, nil, err
		}
		var st mcpSecretsStatus
		path := "/admin/tenants/" + url.PathEscape(id) + "/secrets"
		if err := c.Do(ctx, http.MethodGet, path, nil, &st); err != nil {
			return nil, nil, err
		}
		return jsonResult(map[string]any{
			"mode":        "central",
			"server":      srv,
			"tenant":      id,
			"referenced":  st.Referenced,
			"set":         st.Set,
			"missing":     st.Missing,
			"deployed":    st.Deployed,
			"set_command": "supacraft secrets set NAME --server=" + srv,
			"note":        "Only secret names are reported. The user sets a missing value with the CLI; never ask for or handle the secret value in chat.",
		}), nil, nil
	}

	raw, err := os.ReadFile(filepath.Join(p.Dir, project.FileName))
	if err != nil {
		return nil, nil, err
	}
	var cfg map[string]any
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, nil, err
	}
	referenced := envref.Names(cfg)
	sort.Strings(referenced)

	env := p.Env()
	set := make([]string, 0, len(referenced))
	missing := make([]string, 0)
	for _, name := range referenced {
		if v, ok := env[name]; ok && v != "" {
			set = append(set, name)
		} else {
			missing = append(missing, name)
		}
	}
	return jsonResult(map[string]any{
		"mode":        "local",
		"tenant":      id,
		"referenced":  referenced,
		"set":         set,
		"missing":     missing,
		"set_command": "supacraft secrets set NAME",
		"note":        "Only secret names are reported. Put values in the project .env or set them with the CLI; never ask for or handle the secret value in chat.",
	}), nil, nil
}
