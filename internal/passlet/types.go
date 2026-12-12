package passlet

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"
)

const ServerDeadline = 120 * time.Second

// QueueTimeout bounds how long a request may wait behind earlier confirmations.
// It is independent of ServerDeadline, which bounds the human confirmation and
// credential work once the request reaches the front of the queue.
const QueueTimeout = 120 * time.Second

// Worst-case request lifetime is QueueTimeout + ServerDeadline plus credential
// work. Clients wait for both phases, so their deadline covers both plus slack.
const ClientDeadline = 250 * time.Second
const ConnectDeadline = 5 * time.Second

// ShutdownGrace is the time in-flight requests get to reach a terminal state
// after the service receives a stop signal.
const ShutdownGrace = 5 * time.Second

type Request struct {
	Agent        string            `json:"agent,omitempty"`
	Organization string            `json:"organization,omitempty"`
	Account      string            `json:"account,omitempty"`
	Repositories []string          `json:"repositories"`
	Permissions  map[string]string `json:"permissions"`
}
type Caller struct {
	Transport string   `json:"transport"`
	KeyID     string   `json:"key_id,omitempty"`
	NodeID    string   `json:"node_id"`
	Name      string   `json:"name"`
	User      string   `json:"user,omitempty"`
	Tags      []string `json:"tags,omitempty"`
}
type Grant struct {
	Organization string            `json:"organization,omitempty"`
	Account      string            `json:"account,omitempty"`
	ID           string            `json:"grant_id"`
	Token        string            `json:"token"`
	ExpiresAt    time.Time         `json:"expires_at"`
	Repositories []string          `json:"repositories"`
	Permissions  map[string]string `json:"permissions"`
	User         string            `json:"user"`
}

var component = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$`)
var githubHandle = regexp.MustCompile(`^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`)

func (r *Request) Validate() error {
	if len(r.Agent) > 40 || r.Agent != strings.TrimSpace(r.Agent) || r.Agent != safeLabel(r.Agent) {
		return errors.New("invalid_agent_label")
	}
	if len(r.Repositories) > 100 || len(r.Permissions) < 1 || len(r.Permissions) > 9 {
		return errors.New("invalid_request")
	}
	scope := "repository"
	if r.Organization != "" {
		scope = "organization"
	}
	if r.Account != "" {
		scope = "account"
	}
	if (r.Organization != "" && r.Account != "") || (scope != "repository" && len(r.Repositories) != 0) || (scope == "repository" && len(r.Repositories) == 0) {
		return errors.New("choose_one_scope_repositories_organization_or_account")
	}
	if scope != "repository" {
		target := r.Organization
		if scope == "account" {
			target = r.Account
		}
		if !githubHandle.MatchString(target) || len(target) > 39 {
			return errors.New("invalid_scope_target")
		}
		r.Organization = strings.ToLower(r.Organization)
		r.Account = strings.ToLower(r.Account)
	}
	seen := map[string]bool{}
	owner := ""
	for i, repo := range r.Repositories {
		pieces := strings.Split(repo, "/")
		if len(pieces) != 2 || !component.MatchString(pieces[0]) || !component.MatchString(pieces[1]) {
			return errors.New("invalid_repository")
		}
		repo = strings.ToLower(repo)
		if seen[repo] {
			return errors.New("duplicate_repository")
		}
		seen[repo] = true
		if owner != "" && owner != strings.ToLower(pieces[0]) {
			return errors.New("one_owner_per_request")
		}
		owner = strings.ToLower(pieces[0])
		r.Repositories[i] = repo
	}
	if _, hasMetadata := r.Permissions["metadata"]; !hasMetadata && len(r.Permissions) > 8 {
		return errors.New("invalid_request")
	}
	for k, v := range r.Permissions {
		if !validPermission(k, v) {
			return errors.New("invalid_permission")
		}
	}
	for name := range r.Permissions {
		if name != "metadata" && permissionCatalog[name].Scope != scope {
			return errors.New("permission_requires_" + permissionCatalog[name].Scope + "_scope")
		}
	}
	// Metadata read is intrinsic to GitHub repository tokens.
	r.Permissions["metadata"] = "read"
	sort.Strings(r.Repositories)
	return nil
}
func safeLabel(s string) string {
	var b strings.Builder
	for _, c := range s {
		if c >= 32 && c <= 126 {
			b.WriteRune(c)
		}
	}
	s = b.String()
	if len(s) > 100 {
		s = s[:100]
	}
	return s
}
func (c Caller) displayName() string {
	return safeLabel(c.Name)
}

func (r Request) Prompt(c Caller) string {
	keys := make([]string, 0, len(r.Permissions))
	for k := range r.Permissions {
		if k != "metadata" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	agent := r.Agent
	if agent == "" {
		agent = "Shell"
	}
	location := c.displayName()
	if c.Transport == "unix" {
		location = "local"
	}
	lines := []string{fmt.Sprintf("grant access to GitHub for:\n• %s from %s\n• 8 hours", agent, location), ""}
	switch {
	case r.Organization != "":
		lines = append(lines, "Organization: "+r.Organization, "", "Repositories:", "• all")
	case r.Account != "":
		lines = append(lines, "Account: "+r.Account, "", "Repositories:", "• all")
	default:
		lines = append(lines, "Repositories:")
	}
	var suffix []string
	if len(keys) > 0 {
		suffix = []string{"", "Permissions:"}
	}
	for _, k := range keys {
		suffix = append(suffix, "• "+k+": "+r.Permissions[k])
	}
	for shown := len(r.Repositories); ; shown-- {
		body := append([]string(nil), lines...)
		for _, repo := range r.Repositories[:shown] {
			body = append(body, "• "+repo)
		}
		if remaining := len(r.Repositories) - shown; remaining > 0 {
			if shown == 0 {
				owner, _, _ := strings.Cut(r.Repositories[0], "/")
				body = append(body, "Owner: "+owner)
			}
			body = append(body, fmt.Sprintf("and %d additional repositories", remaining))
		}
		prompt := strings.Join(append(body, suffix...), "\n")
		if len(prompt) <= 650 || shown == 0 {
			return prompt
		}
	}
}
func strictJSON(data []byte, v any) error {
	d := json.NewDecoder(strings.NewReader(string(data)))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return errors.New("invalid_json")
	}
	if d.More() {
		return errors.New("invalid_json")
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("invalid_json")
	}
	return nil
}
