package auth

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/idtoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/oauth"
)

// TokenCredentials returns a gRPC dial option that attaches Google ID tokens
// for the given audience (the Cloud Run service URL).
//
// It first tries idtoken.NewTokenSource (works with service accounts and the
// metadata server). If that fails (e.g. local dev with user credentials), it
// falls back to shelling out to `gcloud auth print-identity-token`.
func TokenCredentials(ctx context.Context, audience string) (grpc.DialOption, error) {
	ts, err := idtoken.NewTokenSource(ctx, audience)
	if err != nil {
		ts = &gcloudTokenSource{}
	}
	return grpc.WithPerRPCCredentials(oauth.TokenSource{TokenSource: ts}), nil
}

// gcloudTokenSource fetches ID tokens by shelling out to gcloud.
type gcloudTokenSource struct {
	mu    sync.Mutex
	token *oauth2.Token
}

func (g *gcloudTokenSource) Token() (*oauth2.Token, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.token != nil && g.token.Valid() {
		return g.token, nil
	}

	var stdout, stderr bytes.Buffer
	cmd := exec.Command("gcloud", "auth", "print-identity-token")
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("gcloud auth print-identity-token: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	g.token = &oauth2.Token{
		AccessToken: strings.TrimSpace(stdout.String()),
		Expiry:      time.Now().Add(30 * time.Minute),
	}
	return g.token, nil
}
