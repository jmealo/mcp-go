package client

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// TestInProcessSkillsRoundTrip lists, gets and reads a served skill the way a
// host does, and checks each file's bytes against the listed digest and size.
func TestInProcessSkillsRoundTrip(t *testing.T) {
	fsys := fstest.MapFS{
		"pdf/SKILL.md":          {Data: []byte("---\nname: pdf\ndescription: Fill PDF forms\n---\nSee templates/form.md.\n")},
		"pdf/templates/form.md": {Data: []byte("form\n")},
		"pdf/logo.bin":          {Data: []byte{0xff, 0x00}},
	}
	skill, err := server.NewSkillFromFS(fsys, "pdf")
	require.NoError(t, err)
	srv := server.NewMCPServer("skills", "1.0.0")
	srv.AddSkills(skill)

	c, err := NewInProcessClient(srv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ctx := t.Context()
	require.NoError(t, c.Start(ctx))
	_, err = c.Initialize(ctx, mcp.InitializeRequest{})
	require.NoError(t, err)

	list, err := c.ListSkills(ctx, mcp.ListSkillsRequest{})
	require.NoError(t, err)
	require.Len(t, list.Skills, 1)

	got, err := c.GetSkill(ctx, mcp.GetSkillRequest{Params: mcp.GetSkillParams{URI: "skill://pdf/SKILL.md"}})
	require.NoError(t, err)
	assert.Equal(t, list.Skills[0], got.Skill)

	for _, f := range got.Skill.Resources.Files {
		read, err := c.ReadSkillResource(ctx, f.URI)
		require.NoError(t, err, f.URI)
		require.Len(t, read.Contents, 1)
		var data []byte
		switch contents := read.Contents[0].(type) {
		case mcp.TextResourceContents:
			data = []byte(contents.Text)
		case mcp.BlobResourceContents:
			data, err = base64.StdEncoding.DecodeString(contents.Blob)
			require.NoError(t, err)
		}
		sum := sha256.Sum256(data)
		assert.Equal(t, f.Digest, "sha256:"+hex.EncodeToString(sum[:]), f.URI)
		assert.Equal(t, f.Size, int64(len(data)), f.URI)
	}
}
