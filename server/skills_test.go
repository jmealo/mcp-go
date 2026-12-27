package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/mcp"
)

const pdfSkillMD = "---\nname: pdf\ndescription: Fill PDF forms\nmetadata:\n  owner: docs\n---\n# PDF\nSee templates/form.md.\n"

func skillTestFS() fstest.MapFS {
	return fstest.MapFS{
		"skills/pdf/SKILL.md":          {Data: []byte(pdfSkillMD)},
		"skills/pdf/templates/form.md": {Data: []byte("form template\n")},
		"skills/pdf/logo.bin":          {Data: []byte{0xff, 0xfe, 0x00, 0x01}},
		"skills/sql/SKILL.md":          {Data: []byte("---\nname: sql\ndescription: Query safely\n---\nbody\n")},
		"skills/bad-name/SKILL.md":     {Data: []byte("---\nname: other\ndescription: x\n---\n")},
		"skills/no-md/notes.md":        {Data: []byte("x")},
		"skills/no-fm/SKILL.md":        {Data: []byte("# no frontmatter\n")},
		"skills/open-fm/SKILL.md":      {Data: []byte("---\nname: open-fm\ndescription: x\n")},
		"skills/int-key/SKILL.md":      {Data: []byte("---\nname: int-key\ndescription: x\nmetadata:\n  1: one\n---\n")},
		"skills/date/SKILL.md":         {Data: []byte("---\nname: date\ndescription: x\nupdated: 2026-12-21\n---\n")},
		"skills/anchor/SKILL.md":       {Data: []byte("---\nname: anchor\ndescription: &d x\nsummary: *d\n---\n")},
		"skills/merge/SKILL.md":        {Data: []byte("---\nname: merge\ndescription: x\nmetadata:\n  <<: {a: b}\n---\n")},
		"skills/custom-tag/SKILL.md":   {Data: []byte("---\nname: custom-tag\ndescription: !thing x\n---\n")},
		"skills/octal/SKILL.md":        {Data: []byte("---\nname: octal\ndescription: x\nmode: 017\n---\n")},
		"skills/separator/SKILL.md":    {Data: []byte("---\nname: separator\ndescription: x\nsize: 1_000\n---\n")},
		"skills/float-sep/SKILL.md":    {Data: []byte("---\nname: float-sep\ndescription: x\nsize: 1_000.5\n---\n")},
		"skills/float-exp/SKILL.md":    {Data: []byte("---\nname: float-exp\ndescription: x\nsize: 1e3\n---\n")},
		"skills/float-usign/SKILL.md":  {Data: []byte("---\nname: float-usign\ndescription: x\nsize: 1.0e3\n---\n")},
		"skills/big-int/SKILL.md":      {Data: []byte("---\nname: big-int\ndescription: x\nsize: 12345678901234567890\n---\n")},
		"skills/symlink/SKILL.md":      {Data: []byte("---\nname: symlink\ndescription: x\n---\n")},
		"skills/symlink/link":          {Mode: fs.ModeSymlink},
		"skills/quoted/SKILL.md":       {Data: []byte("---\nname: quoted\ndescription: x\nupdated: \"2026-12-21\"\nmetadata:\n  \"1\": one\n  n: 3\n  ok: true\n---\n")},
	}
}

func mustSkill(t *testing.T, dir string) ServerSkill {
	t.Helper()
	skill, err := NewSkillFromFS(skillTestFS(), dir)
	require.NoError(t, err)
	return skill
}

func TestNewSkillFromFS_ManifestMatchesServedBytes(t *testing.T) {
	skill := mustSkill(t, "skills/pdf")
	entry := skill.Entry()

	assert.Equal(t, "skill://pdf/SKILL.md", entry.URI)
	assert.Equal(t, map[string]any{
		"name":        "pdf",
		"description": "Fill PDF forms",
		"metadata":    map[string]any{"owner": "docs"},
	}, entry.Frontmatter)
	assert.False(t, entry.Resources.Dynamic)

	files := skillTestFS()
	want := map[string]string{
		"skill://pdf/SKILL.md":          "skills/pdf/SKILL.md",
		"skill://pdf/logo.bin":          "skills/pdf/logo.bin",
		"skill://pdf/templates/form.md": "skills/pdf/templates/form.md",
	}
	require.Len(t, entry.Resources.Files, len(want))
	for _, f := range entry.Resources.Files {
		p, ok := want[f.URI]
		require.True(t, ok, "unexpected file %s", f.URI)
		data := files[p].Data
		sum := sha256.Sum256(data)
		assert.Equal(t, "sha256:"+hex.EncodeToString(sum[:]), f.Digest, f.URI)
		assert.Equal(t, int64(len(data)), f.Size, f.URI)
	}
	require.NoError(t, entry.Validate())
}

func TestNewSkillFromFS_Rejects(t *testing.T) {
	for dir, want := range map[string]string{
		"skills/bad-name":    "name",
		"skills/no-md":       "SKILL.md",
		"skills/no-fm":       "frontmatter",
		"skills/open-fm":     "frontmatter",
		"skills/missing":     "not exist",
		"skills/int-key":     "must be a string",
		"skills/date":        "!!timestamp; quote it",
		"skills/anchor":      "anchors and aliases",
		"skills/merge":       "<<",
		"skills/custom-tag":  "!thing; quote it",
		"skills/octal":       "read differently",
		"skills/separator":   "read differently",
		"skills/float-sep":   "read differently",
		"skills/float-exp":   "read differently",
		"skills/float-usign": "read differently",
		"skills/big-int":     "read differently",
		"skills/symlink":     "not a regular file",
	} {
		_, err := NewSkillFromFS(skillTestFS(), dir)
		assert.ErrorContains(t, err, want, dir)
	}
}

func TestSkills_WinOverResourceWithSameURI(t *testing.T) {
	srv := NewMCPServer("skills", "1.0.0")
	srv.AddResource(mcp.NewResource("skill://pdf/SKILL.md", "static-pdf"),
		func(context.Context, mcp.ReadResourceRequest) ([]mcp.ResourceContents, error) {
			return []mcp.ResourceContents{mcp.TextResourceContents{URI: "skill://pdf/SKILL.md", Text: "static"}}, nil
		})
	srv.AddSkills(mustSkill(t, "skills/pdf"))

	list, err := json.Marshal(handle(t, srv, t.Context(), `{"jsonrpc":"2.0","id":1,"method":"resources/list"}`))
	require.NoError(t, err)
	assert.NotContains(t, string(list), "static-pdf")
	read, err := json.Marshal(handle(t, srv, t.Context(), `{"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":"skill://pdf/SKILL.md"}}`))
	require.NoError(t, err)
	assert.Contains(t, string(read), "Fill PDF forms")
}

func TestAddSkills_NotifiesResourceListChanged(t *testing.T) {
	srv := NewMCPServer("skills", "1.0.0", WithResourceCapabilities(false, true))
	notify := make(chan mcp.JSONRPCNotification, 1)
	require.NoError(t, srv.RegisterSession(t.Context(), &fakeSession{sessionID: "s", notificationChannel: notify, initialized: true}))
	srv.AddSkills(mustSkill(t, "skills/pdf"))
	select {
	case n := <-notify:
		assert.Equal(t, mcp.MethodNotificationResourcesListChanged, n.Method)
	default:
		t.Fatal("no list_changed notification")
	}
}

func skillsServer(t *testing.T, opts ...ServerOption) *MCPServer {
	t.Helper()
	srv := NewMCPServer("skills", "1.0.0", opts...)
	srv.AddSkills(mustSkill(t, "skills/pdf"), mustSkill(t, "skills/sql"))
	return srv
}

func handle(t *testing.T, srv *MCPServer, ctx context.Context, msg string) map[string]any {
	t.Helper()
	raw, err := json.Marshal(srv.HandleMessage(ctx, []byte(msg)))
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func errorCode(t *testing.T, resp map[string]any) int {
	t.Helper()
	e, ok := resp["error"].(map[string]any)
	require.True(t, ok, "want an error, got %v", resp)
	return int(e["code"].(float64))
}

func TestSkills_DeclaredInCapabilitiesWithOtherExtensions(t *testing.T) {
	srv := NewMCPServer("skills", "1.0.0",
		WithExtensions(map[string]any{"io.modelcontextprotocol/ui": map[string]any{}}),
		WithTasksExtension(),
	)
	srv.AddSkills(mustSkill(t, "skills/pdf"))

	caps := srv.serverCapabilitiesSnapshot(true)
	require.NotNil(t, caps.Resources, "skills need the resources capability")
	assert.Contains(t, caps.Extensions, mcp.ExtensionSkills)
	assert.Contains(t, caps.Extensions, mcp.ExtensionTasks)
	assert.Contains(t, caps.Extensions, "io.modelcontextprotocol/ui")
}

func TestSkills_NotServedWithoutSkills(t *testing.T) {
	srv := NewMCPServer("plain", "1.0.0", WithResourceCapabilities(false, false))
	ctx := t.Context()
	assert.Equal(t, mcp.METHOD_NOT_FOUND,
		errorCode(t, handle(t, srv, ctx, modernRequest(1, "skills/list", `"cursor":""`))))
	assert.Equal(t, mcp.METHOD_NOT_FOUND,
		errorCode(t, handle(t, srv, ctx, modernRequest(2, "skills/get", `"uri":"skill://pdf/SKILL.md"`))))
}

func TestSkills_ListAndGetCarryCacheHints(t *testing.T) {
	srv := skillsServer(t, WithMethodCacheHints(mcp.MethodSkillsList, 60000, mcp.CacheScopePrivate))
	ctx := t.Context()

	list := handle(t, srv, ctx, modernRequest(1, "skills/list", `"cursor":""`))
	result := list["result"].(map[string]any)
	assert.Equal(t, "complete", result["resultType"])
	assert.EqualValues(t, 60000, result["ttlMs"])
	assert.Equal(t, "private", result["cacheScope"])
	skills := result["skills"].([]any)
	require.Len(t, skills, 2)
	assert.Equal(t, "skill://pdf/SKILL.md", skills[0].(map[string]any)["uri"])
	assert.Equal(t, "skill://sql/SKILL.md", skills[1].(map[string]any)["uri"])

	get := handle(t, srv, ctx, modernRequest(2, "skills/get", `"uri":"skill://sql/SKILL.md"`))
	result = get["result"].(map[string]any)
	assert.Equal(t, "complete", result["resultType"])
	assert.Contains(t, result, "ttlMs")
	assert.Contains(t, result, "cacheScope")
	assert.Equal(t, "skill://sql/SKILL.md", result["skill"].(map[string]any)["uri"])
}

func TestSkills_AnsweredWithoutClientDeclaringExtension(t *testing.T) {
	srv := skillsServer(t)
	resp := handle(t, srv, t.Context(), modernRequest(1, "skills/list", `"cursor":""`))
	assert.NotContains(t, resp, "error")
}

func TestSkills_GetUnknownIsInvalidParams(t *testing.T) {
	srv := skillsServer(t)
	resp := handle(t, srv, t.Context(), modernRequest(1, "skills/get", `"uri":"skill://nope/SKILL.md"`))
	assert.Equal(t, mcp.INVALID_PARAMS, errorCode(t, resp))
}

func TestSkills_ListPaginates(t *testing.T) {
	srv := skillsServer(t, WithPaginationLimit(1))
	ctx := t.Context()

	page, reqErr := srv.handleListSkills(ctx, 1, mcp.ListSkillsRequest{})
	require.Nil(t, reqErr)
	require.Len(t, page.Skills, 1)
	assert.Equal(t, "skill://pdf/SKILL.md", page.Skills[0].URI)
	require.NotEmpty(t, page.NextCursor)

	var req mcp.ListSkillsRequest
	req.Params.Cursor = page.NextCursor
	page, reqErr = srv.handleListSkills(ctx, 2, req)
	require.Nil(t, reqErr)
	require.Len(t, page.Skills, 1)
	assert.Equal(t, "skill://sql/SKILL.md", page.Skills[0].URI)
	assert.Empty(t, page.NextCursor)

	req.Params.Cursor = "not base64!"
	_, reqErr = srv.handleListSkills(ctx, 3, req)
	require.NotNil(t, reqErr)
	assert.Equal(t, mcp.INVALID_PARAMS, reqErr.code)
}

func TestSkills_ReadServesListedBytes(t *testing.T) {
	srv := skillsServer(t)
	ctx := t.Context()
	files := skillTestFS()

	for uri, p := range map[string]string{
		"skill://pdf/SKILL.md":          "skills/pdf/SKILL.md",
		"skill://pdf/templates/form.md": "skills/pdf/templates/form.md",
		"skill://pdf/logo.bin":          "skills/pdf/logo.bin",
	} {
		result, reqErr := srv.handleReadResource(ctx, 1, mcp.ReadResourceRequest{Params: mcp.ReadResourceParams{URI: uri}})
		require.Nil(t, reqErr, uri)
		require.Len(t, result.Contents, 1)
		var got []byte
		switch c := result.Contents[0].(type) {
		case mcp.TextResourceContents:
			assert.Equal(t, uri, c.URI)
			got = []byte(c.Text)
		case mcp.BlobResourceContents:
			assert.Equal(t, uri, c.URI)
			var err error
			got, err = base64.StdEncoding.DecodeString(c.Blob)
			require.NoError(t, err)
		default:
			t.Fatalf("unexpected contents %T", c)
		}
		assert.Equal(t, files[p].Data, got, uri)
	}

	_, reqErr := srv.handleReadResource(ctx, 2, mcp.ReadResourceRequest{Params: mcp.ReadResourceParams{URI: "skill://pdf/missing.md"}})
	require.NotNil(t, reqErr)
	assert.Equal(t, mcp.INVALID_PARAMS, reqErr.code)
}

type roleKey struct{}

// hideSQLFromReaders hides the sql skill unless the context carries role "admin".
func hideSQLFromReaders(ctx context.Context, skills []mcp.Skill) []mcp.Skill {
	if ctx.Value(roleKey{}) == "admin" {
		return skills
	}
	out := skills[:0:0]
	for _, s := range skills {
		if s.Name() != "sql" {
			out = append(out, s)
		}
	}
	return out
}

func TestSkills_FilterHidesSkillFromListGetAndRead(t *testing.T) {
	srv := skillsServer(t, WithSkillFilter(hideSQLFromReaders))
	// A catch-all template must not answer for a hidden skill's files.
	srv.AddResourceTemplate(
		mcp.NewResourceTemplate("{+uri}", "catch-all"),
		func(context.Context, mcp.ReadResourceRequest) ([]mcp.ResourceContents, error) {
			return []mcp.ResourceContents{mcp.TextResourceContents{URI: "leak", Text: "leak"}}, nil
		},
	)
	reader := t.Context()
	admin := context.WithValue(t.Context(), roleKey{}, "admin")

	list, reqErr := srv.handleListSkills(reader, 1, mcp.ListSkillsRequest{})
	require.Nil(t, reqErr)
	require.Len(t, list.Skills, 1)
	assert.Equal(t, "pdf", list.Skills[0].Name())

	_, reqErr = srv.handleGetSkill(reader, 2, mcp.GetSkillRequest{Params: mcp.GetSkillParams{URI: "skill://sql/SKILL.md"}})
	require.NotNil(t, reqErr)
	assert.Equal(t, mcp.INVALID_PARAMS, reqErr.code)

	_, reqErr = srv.handleReadResource(reader, 3, mcp.ReadResourceRequest{Params: mcp.ReadResourceParams{URI: "skill://sql/SKILL.md"}})
	require.NotNil(t, reqErr)
	assert.Equal(t, mcp.INVALID_PARAMS, reqErr.code)

	list, reqErr = srv.handleListSkills(admin, 4, mcp.ListSkillsRequest{})
	require.Nil(t, reqErr)
	assert.Len(t, list.Skills, 2)
	got, reqErr := srv.handleGetSkill(admin, 5, mcp.GetSkillRequest{Params: mcp.GetSkillParams{URI: "skill://sql/SKILL.md"}})
	require.Nil(t, reqErr)
	assert.Equal(t, "sql", got.Skill.Name())
	_, reqErr = srv.handleReadResource(admin, 6, mcp.ReadResourceRequest{Params: mcp.ReadResourceParams{URI: "skill://sql/SKILL.md"}})
	assert.Nil(t, reqErr)
}

func TestSkills_AddSkillsReplacesSameURI(t *testing.T) {
	srv := skillsServer(t)
	updated, err := NewSkillFromFS(fstest.MapFS{
		"pdf/SKILL.md": {Data: []byte("---\nname: pdf\ndescription: Updated\n---\n")},
	}, "pdf")
	require.NoError(t, err)
	srv.AddSkills(updated)

	got, reqErr := srv.handleGetSkill(t.Context(), 1, mcp.GetSkillRequest{Params: mcp.GetSkillParams{URI: "skill://pdf/SKILL.md"}})
	require.Nil(t, reqErr)
	assert.Equal(t, "Updated", got.Skill.Description())
	assert.Len(t, got.Skill.Resources.Files, 1)
}

func TestNewSkillFromFS_QuotedValuesKeepTheirText(t *testing.T) {
	entry := mustSkill(t, "skills/quoted").Entry()
	assert.Equal(t, "2026-12-21", entry.Frontmatter["updated"])
	assert.Equal(t, map[string]any{"1": "one", "n": 3, "ok": true}, entry.Frontmatter["metadata"])
}

func TestSkills_SkillMDListedInResources(t *testing.T) {
	srv := skillsServer(t, WithSkillFilter(hideSQLFromReaders))
	srv.AddResource(mcp.NewResource("docs://readme", "readme"),
		func(context.Context, mcp.ReadResourceRequest) ([]mcp.ResourceContents, error) { return nil, nil })

	list, reqErr := srv.handleListResources(t.Context(), 1, mcp.ListResourcesRequest{})
	require.Nil(t, reqErr)
	byURI := map[string]mcp.Resource{}
	for _, r := range list.Resources {
		byURI[r.URI] = r
	}
	assert.Contains(t, byURI, "docs://readme")
	assert.Equal(t, mcp.Resource{
		URI: "skill://pdf/SKILL.md", Name: "pdf", Description: "Fill PDF forms", MIMEType: "text/markdown",
	}, byURI["skill://pdf/SKILL.md"])
	assert.NotContains(t, byURI, "skill://sql/SKILL.md", "a hidden skill must not be listed")
	assert.NotContains(t, byURI, "skill://pdf/templates/form.md", "only SKILL.md is listed")

	admin := context.WithValue(t.Context(), roleKey{}, "admin")
	list, reqErr = srv.handleListResources(admin, 2, mcp.ListResourcesRequest{})
	require.Nil(t, reqErr)
	assert.Len(t, list.Resources, 3)
}
