// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package check

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"runtime"

	"github.com/redpanda-data/redpanda/src/go/rpk/pkg/httpapi"
	"github.com/redpanda-data/redpanda/src/go/rpk/pkg/plugin"
)

const pluginBaseURL = "https://rpk-plugins.redpanda.com"

type checkArtifact struct {
	Path   string `json:"path"`
	Sha256 string `json:"sha256"`
}

type archive struct {
	Version   string                   `json:"version"`
	IsLatest  bool                     `json:"is_latest"`
	Artifacts map[string]checkArtifact `json:"artifacts"`
}

type checkManifest struct {
	Archives []archive `json:"archives"`
}

func (c *checkManifest) LatestArtifact() (checkArtifact, string, error) {
	osArch := runtime.GOOS + "-" + runtime.GOARCH
	for _, a := range c.Archives {
		if a.IsLatest {
			if artifact, ok := a.Artifacts[osArch]; ok {
				return artifact, a.Version, nil
			}
			return checkArtifact{}, "", fmt.Errorf("no artifact found for os-arch: %s in our latest release. Please report this issue with Redpanda Support", osArch)
		}
	}
	return checkArtifact{}, "", errors.New("no latest artifact found. Please report this issue with Redpanda Support")
}

func (c *checkManifest) ArtifactVersion(version string) (checkArtifact, error) {
	osArch := runtime.GOOS + "-" + runtime.GOARCH
	for _, a := range c.Archives {
		if a.Version == version {
			if artifact, ok := a.Artifacts[osArch]; ok {
				return artifact, nil
			}
			return checkArtifact{}, fmt.Errorf("no artifact found for os-arch: %s in Redpanda Check version %q. Please report this issue with Redpanda Support", osArch, version)
		}
	}
	return checkArtifact{}, fmt.Errorf("unable to find version %q", version)
}

type checkRepoClient struct {
	cl   *httpapi.Client
	os   string
	arch string
}

func newRepoClient() (*checkRepoClient, error) {
	timeout, err := plugin.GetPluginDownloadTimeout()
	if err != nil {
		return nil, err
	}
	return &checkRepoClient{
		cl: httpapi.NewClient(
			httpapi.HTTPClient(&http.Client{
				Timeout: timeout,
			}),
		),
		os:   runtime.GOOS,
		arch: runtime.GOARCH,
	}, nil
}

func (c *checkRepoClient) Manifest(ctx context.Context) (*checkManifest, error) {
	var manifest checkManifest
	path := fmt.Sprintf("%v/check/manifest.json", getPluginURL())
	err := c.cl.Get(ctx, path, nil, &manifest)
	if err != nil {
		return nil, fmt.Errorf("unable to retrieve Redpanda Check manifest: %v", err)
	}
	return &manifest, nil
}

func getPluginURL() string {
	url := pluginBaseURL
	if repoURL := os.Getenv("RPK_PLUGIN_REPOSITORY"); repoURL != "" {
		url = repoURL
	}
	return url
}
