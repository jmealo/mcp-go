package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"mime"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"

	"github.com/mark3labs/mcp-go/mcp"
)

// skillURIScheme is the scheme of the URIs this server gives skill files.
const skillURIScheme = "skill://"

// ServerSkill is a skill the server serves under the Skills extension: its
// skills/list entry and the bytes of every file the entry lists. Build one
// with [NewSkillFromFS], which computes the entry from the bytes, so the
// manifest and the served files cannot disagree.
type ServerSkill struct {
	entry mcp.Skill
	// files maps each file URI in entry.Resources to its bytes.
	files map[string][]byte
}

// Entry returns the skill's skills/list entry.
func (s ServerSkill) Entry() mcp.Skill { return s.entry }

// SkillFilterFunc filters the skills a request can see, typically by the
// caller's identity. A skill a filter removes is left out of skills/list, and
// skills/get and resources/read answer for it as for an unknown skill.
type SkillFilterFunc func(ctx context.Context, skills []mcp.Skill) []mcp.Skill

// WithSkillFilter adds a filter applied to skills/list, skills/get, and
// resources/read of skill files. Filters run in the order added.
func WithSkillFilter(filter SkillFilterFunc) ServerOption {
	return func(s *MCPServer) {
		s.skillFiltersMu.Lock()
		s.skillFilters = append(s.skillFilters, filter)
		s.skillFiltersMu.Unlock()
	}
}

// NewSkillFromFS reads the skill in directory dir of fsys. The skill's name is
// the last element of dir and must equal the name in SKILL.md's frontmatter.
// Every file under dir is served, at skill://<name>/<path>.
//
// It returns an error for a skill clients could read differently: one with a
// file that is not regular (such as a symlink), or with frontmatter that uses
// anchors, aliases, merge keys, non-string keys, custom tags, unquoted
// timestamps, or numbers YAML versions disagree on (017, 1_000, 1e3). Quote such
// values. mcp.Skill.Validate gives the other limits.
func NewSkillFromFS(fsys fs.FS, dir string) (ServerSkill, error) {
	name := path.Base(dir)
	prefix := skillURIScheme + name + "/"
	skill := ServerSkill{files: make(map[string][]byte)}
	var manifest []mcp.SkillFile
	err := fs.WalkDir(fsys, dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%s is not a regular file", p)
		}
		data, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		rel := strings.TrimPrefix(p, dir+"/")
		segments := strings.Split(rel, "/")
		for i, segment := range segments {
			segments[i] = url.PathEscape(segment)
		}
		uri := prefix + strings.Join(segments, "/")
		sum := sha256.Sum256(data)
		manifest = append(manifest, mcp.SkillFile{
			URI:    uri,
			Digest: "sha256:" + hex.EncodeToString(sum[:]),
			Size:   int64(len(data)),
		})
		skill.files[uri] = data
		return nil
	})
	if err != nil {
		return ServerSkill{}, fmt.Errorf("skill %s: %w", dir, err)
	}

	skillMD, ok := skill.files[prefix+"SKILL.md"]
	if !ok {
		return ServerSkill{}, fmt.Errorf("skill %s: no SKILL.md", dir)
	}
	frontmatter, err := parseSkillFrontmatter(skillMD)
	if err != nil {
		return ServerSkill{}, fmt.Errorf("skill %s: SKILL.md: %w", dir, err)
	}
	sort.Slice(manifest, func(i, j int) bool { return manifest[i].URI < manifest[j].URI })
	skill.entry = mcp.Skill{
		URI:         prefix + "SKILL.md",
		Frontmatter: frontmatter,
		Resources:   mcp.SkillResources{Files: manifest},
	}
	if err := skill.entry.Validate(); err != nil {
		return ServerSkill{}, fmt.Errorf("skill %s: %w", dir, err)
	}
	if _, err := json.Marshal(skill.entry); err != nil {
		return ServerSkill{}, fmt.Errorf("skill %s: entry is not valid JSON: %w", dir, err)
	}
	return skill, nil
}

// skillMDResource is the resources/list entry for a skill's SKILL.md, named
// and described as its frontmatter is.
func skillMDResource(skill mcp.Skill) mcp.Resource {
	return mcp.Resource{
		URI:         skill.URI,
		Name:        skill.Name(),
		Description: skill.Description(),
		MIMEType:    "text/markdown",
	}
}

// parseSkillFrontmatter returns the YAML frontmatter that opens a SKILL.md,
// between a first line of "---" and the next line of "---".
func parseSkillFrontmatter(data []byte) (map[string]any, error) {
	data = bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	rest, ok := bytes.CutPrefix(data, []byte("---\n"))
	if !ok {
		return nil, errors.New("does not begin with a --- frontmatter line")
	}
	var block []byte
	if before, _, found := bytes.Cut(rest, []byte("\n---\n")); found {
		block = before
	} else if before, found := bytes.CutSuffix(rest, []byte("\n---")); found {
		block = before
	} else {
		return nil, errors.New("frontmatter has no closing --- line")
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(block, &doc); err != nil {
		return nil, fmt.Errorf("frontmatter: %w", err)
	}
	if err := checkFrontmatterNode(&doc); err != nil {
		return nil, fmt.Errorf("frontmatter: %w", err)
	}
	var frontmatter map[string]any
	if err := doc.Decode(&frontmatter); err != nil {
		return nil, fmt.Errorf("frontmatter: %w", err)
	}
	if frontmatter == nil {
		return nil, errors.New("frontmatter is empty")
	}
	return frontmatter, nil
}

// frontmatterTags are the YAML types that keep their value when a client
// parses SKILL.md and compares it with the entry's JSON frontmatter.
var frontmatterTags = map[string]bool{
	"!!str": true, "!!int": true, "!!float": true, "!!bool": true, "!!null": true,
	"!!map": true, "!!seq": true,
}

// plainFloat is the float form every YAML version reads the same: YAML 1.1
// reads 1e3 and 1.0e3 as strings, because it needs a point and a signed exponent.
var plainFloat = regexp.MustCompile(`^-?[0-9]+\.[0-9]+([eE][-+][0-9]+)?$`)

// plainInt reports whether v is a decimal int64 with no leading zero, plus
// sign or separators: the integer form every YAML version reads the same.
func plainInt(v string) bool {
	n, err := strconv.ParseInt(v, 10, 64)
	return err == nil && strconv.FormatInt(n, 10) == v
}

// checkFrontmatterNode rejects YAML whose JSON form would differ from what a
// client reads in SKILL.md: anchors and aliases, merge keys, non-string keys,
// and values YAML retypes, such as unquoted timestamps.
func checkFrontmatterNode(n *yaml.Node) error {
	if n.Kind == yaml.AliasNode || n.Anchor != "" {
		return fmt.Errorf("line %d: anchors and aliases are not allowed", n.Line)
	}
	if n.Kind != yaml.DocumentNode && !frontmatterTags[n.Tag] {
		return fmt.Errorf("line %d: value %q has YAML type %s; quote it", n.Line, n.Value, n.Tag)
	}
	if n.Tag == "!!int" && !plainInt(n.Value) || n.Tag == "!!float" && !plainFloat.MatchString(n.Value) {
		return fmt.Errorf("line %d: number %q is read differently by YAML versions; quote it", n.Line, n.Value)
	}
	for i, child := range n.Content {
		if n.Kind == yaml.MappingNode && i%2 == 0 && child.Tag != "!!str" {
			return fmt.Errorf("line %d: key %q must be a string; quote it", child.Line, child.Value)
		}
		if err := checkFrontmatterNode(child); err != nil {
			return err
		}
	}
	return nil
}

// AddSkills serves the given skills, replacing any served skill with the same
// URI. It declares the resources capability and the Skills extension.
func (s *MCPServer) AddSkills(skills ...ServerSkill) {
	s.implicitlyRegisterResourceCapabilities()
	s.capabilitiesMu.Lock()
	if _, ok := s.capabilities.extensions[mcp.ExtensionSkills]; !ok {
		s.capabilities.extensions = maps.Clone(s.capabilities.extensions)
		if s.capabilities.extensions == nil {
			s.capabilities.extensions = make(map[string]any)
		}
		s.capabilities.extensions[mcp.ExtensionSkills] = map[string]any{}
	}
	s.capabilitiesMu.Unlock()

	s.skillsMu.Lock()
	if s.skills == nil {
		s.skills = make(map[string]ServerSkill)
	}
	for _, skill := range skills {
		s.skills[skill.entry.URI] = skill
	}
	s.skillsMu.Unlock()

	if s.capabilities.resources.listChanged {
		s.SendNotificationToAllClients(mcp.MethodNotificationResourcesListChanged, nil)
	}
}

// visibleSkills returns the skills the request may see, sorted by URI.
func (s *MCPServer) visibleSkills(ctx context.Context) []mcp.Skill {
	s.skillsMu.RLock()
	skills := make([]mcp.Skill, 0, len(s.skills))
	for _, skill := range s.skills {
		skills = append(skills, skill.entry)
	}
	s.skillsMu.RUnlock()

	s.skillFiltersMu.RLock()
	for _, filter := range s.skillFilters {
		skills = filter(ctx, skills)
	}
	s.skillFiltersMu.RUnlock()
	sort.Slice(skills, func(i, j int) bool { return skills[i].URI < skills[j].URI })
	return skills
}

// visibleSkill returns the served skill with the given SKILL.md URI when the
// request may see it.
func (s *MCPServer) visibleSkill(ctx context.Context, uri string) (ServerSkill, bool) {
	s.skillsMu.RLock()
	skill, ok := s.skills[uri]
	s.skillsMu.RUnlock()
	if !ok {
		return ServerSkill{}, false
	}
	for _, visible := range s.visibleSkills(ctx) {
		if visible.URI == uri {
			return skill, true
		}
	}
	return ServerSkill{}, false
}

// servesSkills reports whether the server declared the Skills extension.
func (s *MCPServer) servesSkills() bool {
	s.capabilitiesMu.RLock()
	defer s.capabilitiesMu.RUnlock()
	_, ok := s.capabilities.extensions[mcp.ExtensionSkills]
	return ok
}

func skillsNotServed(id any) *requestError {
	return &requestError{
		id:   id,
		code: mcp.METHOD_NOT_FOUND,
		err:  fmt.Errorf("skills %w", ErrUnsupported),
	}
}

func (s *MCPServer) handleListSkills(
	ctx context.Context,
	id any,
	request mcp.ListSkillsRequest,
) (*mcp.ListSkillsResult, *requestError) {
	if !s.servesSkills() {
		return nil, skillsNotServed(id)
	}
	skills := s.visibleSkills(ctx)

	start := 0
	if cursor := request.Params.Cursor; cursor != "" {
		after, err := base64.StdEncoding.DecodeString(string(cursor))
		if err != nil {
			return nil, &requestError{id: id, code: mcp.INVALID_PARAMS, err: fmt.Errorf("invalid cursor: %w", err)}
		}
		start = sort.Search(len(skills), func(i int) bool { return skills[i].URI > string(after) })
	}
	end := len(skills)
	if s.paginationLimit != nil && *s.paginationLimit > 0 && end-start > *s.paginationLimit {
		end = start + *s.paginationLimit
	}
	var next mcp.Cursor
	if end < len(skills) {
		next = mcp.Cursor(base64.StdEncoding.EncodeToString([]byte(skills[end-1].URI)))
	}
	return mcp.NewListSkillsResult(skills[start:end], next), nil
}

func (s *MCPServer) handleGetSkill(
	ctx context.Context,
	id any,
	request mcp.GetSkillRequest,
) (*mcp.GetSkillResult, *requestError) {
	if !s.servesSkills() {
		return nil, skillsNotServed(id)
	}
	skill, ok := s.visibleSkill(ctx, request.Params.URI)
	if !ok {
		return nil, &requestError{
			id:   id,
			code: mcp.INVALID_PARAMS,
			err:  fmt.Errorf("unknown skill %q", request.Params.URI),
		}
	}
	return mcp.NewGetSkillResult(skill.entry), nil
}

// readSkillFile answers resources/read for a URI inside a served skill's
// directory. handled is false for any other URI. A file of a skill the request
// may not see is answered as unknown.
func (s *MCPServer) readSkillFile(
	ctx context.Context,
	id any,
	uri string,
) (result *mcp.ReadResourceResult, rerr *requestError, handled bool) {
	rest, ok := strings.CutPrefix(uri, skillURIScheme)
	if !ok {
		return nil, nil, false
	}
	name, _, _ := strings.Cut(rest, "/")
	skillURI := skillURIScheme + name + "/SKILL.md"
	s.skillsMu.RLock()
	_, served := s.skills[skillURI]
	s.skillsMu.RUnlock()
	if !served {
		return nil, nil, false
	}

	skill, visible := s.visibleSkill(ctx, skillURI)
	data, found := skill.files[uri]
	if !visible || !found {
		return nil, &requestError{
			id:   id,
			code: mcp.INVALID_PARAMS,
			err:  fmt.Errorf("unknown skill file %q: %w", uri, ErrResourceNotFound),
		}, true
	}
	return readResourceResult([]mcp.ResourceContents{skillFileContents(uri, data)}), nil, true
}

// skillFileContents returns a file's bytes as text when they are UTF-8, and
// as a blob otherwise, so the bytes a client hashes are the bytes listed.
func skillFileContents(uri string, data []byte) mcp.ResourceContents {
	mimeType := mime.TypeByExtension(path.Ext(uri))
	if path.Ext(uri) == ".md" {
		mimeType = "text/markdown"
	}
	if utf8.Valid(data) {
		if mimeType == "" {
			mimeType = "text/plain"
		}
		return mcp.TextResourceContents{URI: uri, MIMEType: mimeType, Text: string(data)}
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	return mcp.BlobResourceContents{URI: uri, MIMEType: mimeType, Blob: base64.StdEncoding.EncodeToString(data)}
}
