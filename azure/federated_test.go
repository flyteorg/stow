package azure

import (
	"context"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/flyteorg/stow"
)

// A container SAS opens its container without listing the account's, and presigns by reusing
// the SAS on the blob's URL.
func TestSASLocationOpensItsContainerAndPresignsWithTheSAS(t *testing.T) {
	sasQuery := "sv=2024-08-04&sr=c&sp=racwdl&se=2030-01-01T00%3A00%3A00Z&sig=abc%3D"
	loc, err := stow.Dial(Kind, stow.ConfigMap{ConfigAccount: "acct", ConfigSAS: "?" + sasQuery})
	require.NoError(t, err)

	c, err := loc.Container("runs")
	require.NoError(t, err)
	require.Equal(t, "runs", c.ID())

	resp, err := c.PreSignRequest(context.Background(), stow.ClientMethodGet, "a/b.pb", stow.PresignRequestParams{})
	require.NoError(t, err)

	u, err := url.Parse(resp.Url)
	require.NoError(t, err)
	require.Equal(t, "acct.blob.core.windows.net", u.Host)
	require.Equal(t, "/runs/a/b.pb", u.Path)
	want, _ := url.ParseQuery(sasQuery)
	require.Equal(t, want.Get("sig"), u.Query().Get("sig"))
	require.Equal(t, want.Get("sp"), u.Query().Get("sp"))
}

func TestTokenExpiryMustBeRFC3339(t *testing.T) {
	_, err := stow.Dial(Kind, stow.ConfigMap{ConfigAccount: "acct", ConfigToken: "t", ConfigTokenExpiry: "tomorrow"})
	require.ErrorContains(t, err, "RFC 3339")
}
