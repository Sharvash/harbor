//  Copyright Project Harbor Authors
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package proxy

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/docker/distribution"
	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/goharbor/harbor/src/controller/artifact"
	"github.com/goharbor/harbor/src/controller/blob"
	"github.com/goharbor/harbor/src/lib"
	libCache "github.com/goharbor/harbor/src/lib/cache"
	_ "github.com/goharbor/harbor/src/lib/cache/memory"
	"github.com/goharbor/harbor/src/lib/errors"
	proModels "github.com/goharbor/harbor/src/pkg/project/models"
	testproxy "github.com/goharbor/harbor/src/testing/controller/proxy"
)

type localInterfaceMock struct {
	mock.Mock
}

func (l *localInterfaceMock) SendPullEvent(ctx context.Context, repo, tag string) {
	panic("implement me")
}

func (l *localInterfaceMock) GetManifest(ctx context.Context, art lib.ArtifactInfo) (*artifact.Artifact, error) {
	args := l.Called(ctx, art)

	var a *artifact.Artifact
	if args.Get(0) != nil {
		a = args.Get(0).(*artifact.Artifact)
	}
	return a, args.Error(1)
}

func (l *localInterfaceMock) SameArtifact(ctx context.Context, repo, tag, dig string) (bool, error) {
	panic("implement me")
}

func (l *localInterfaceMock) BlobExist(ctx context.Context, art lib.ArtifactInfo) (bool, error) {
	args := l.Called(ctx, art)
	return args.Bool(0), args.Error(1)
}

func (l *localInterfaceMock) PushBlob(localRepo string, desc distribution.Descriptor, bReader io.ReadCloser) error {
	panic("implement me")
}

func (l *localInterfaceMock) PushManifest(repo string, tag string, manifest distribution.Manifest) error {
	args := l.Called(repo, tag, manifest)
	return args.Error(0)
}

func (l *localInterfaceMock) PushManifestList(ctx context.Context, repo string, tag string, man distribution.Manifest) error {
	panic("implement me")
}

func (l *localInterfaceMock) CheckDependencies(ctx context.Context, repo string, man distribution.Manifest) []distribution.Descriptor {
	args := l.Called(ctx, repo, man)
	return args.Get(0).([]distribution.Descriptor)
}

func (l *localInterfaceMock) DeleteManifest(repo, ref string) {
}

func (l *localInterfaceMock) UpdatePullTime(ctx context.Context, art lib.ArtifactInfo) error {
	args := l.Called(ctx, art)
	return args.Error(0)
}

type proxyControllerTestSuite struct {
	suite.Suite
	local  *localInterfaceMock
	remote *testproxy.RemoteInterface
	ctr    Controller
	proj   *proModels.Project
}

func (p *proxyControllerTestSuite) SetupTest() {
	p.local = &localInterfaceMock{}
	p.remote = &testproxy.RemoteInterface{}
	p.proj = &proModels.Project{RegistryID: 1}
	p.ctr = &controller{
		blobCtl:     blob.Ctl,
		artifactCtl: artifact.Ctl,
		local:       p.local,
	}
}

func (p *proxyControllerTestSuite) TestUseLocalManifest_True() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(&artifact.Artifact{}, nil)

	result, _, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.Assert().Nil(err)
	p.Assert().True(result)
}

func (p *proxyControllerTestSuite) TestUseLocalManifest_False() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	desc := &distribution.Descriptor{Digest: digest.Digest(dig)}
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(true, desc, nil)
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(nil, nil)
	result, _, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.Assert().Nil(err)
	p.Assert().False(result)
}

func (p *proxyControllerTestSuite) TestUseLocalManifest_429() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	desc := &distribution.Descriptor{Digest: digest.Digest(dig)}
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(false, desc, errors.New("too many requests").WithCode(errors.RateLimitCode))
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(nil, nil)
	_, _, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.Assert().NotNil(err)
	errors.IsRateLimitError(err)
}

func (p *proxyControllerTestSuite) TestUseLocalManifest_429ToLocal() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	desc := &distribution.Descriptor{Digest: digest.Digest(dig)}
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(false, desc, errors.New("too many requests").WithCode(errors.RateLimitCode))
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(&artifact.Artifact{}, nil)
	result, _, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.Assert().Nil(err)
	p.Assert().True(result)
}

// A manifest list pulled by its upstream digest is served from the cache without any request
// to the remote registry, the mock fails the test when ManifestExist is called
func (p *proxyControllerTestSuite) TestUseLocalManifest_DigestFromCache() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	content := []byte(`{"schemaVersion":2}`)
	contentType := "application/vnd.oci.image.index.v1+json"
	c, err := libCache.New("memory")
	p.Require().NoError(err)
	p.Require().NoError(c.Save(ctx, manifestListKey(art.Repository, art), content))
	p.Require().NoError(c.Save(ctx, manifestListContentTypeKey(art.Repository, art), contentType))
	p.ctr.(*controller).cache = c
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(nil, nil)

	result, man, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.Require().NoError(err)
	p.True(result)
	p.Require().NotNil(man)
	p.Equal(content, man.Content)
	p.Equal(dig, man.Digest)
	p.Equal(contentType, man.ContentType)
	p.remote.AssertNotCalled(p.T(), "ManifestExist", mock.Anything, mock.Anything)
}

// Without the cached manifest list the remote registry is still checked and its error is returned
func (p *proxyControllerTestSuite) TestUseLocalManifest_DigestNotInCache() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	c, err := libCache.New("memory")
	p.Require().NoError(err)
	p.ctr.(*controller).cache = c
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(nil, nil)
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(false, nil, errors.New("too many requests").WithCode(errors.RateLimitCode))

	result, man, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.True(errors.IsRateLimitError(err))
	p.False(result)
	p.Nil(man)
	p.remote.AssertCalled(p.T(), "ManifestExist", mock.Anything, mock.Anything)
}

// The cached content without its content type cannot be served
func (p *proxyControllerTestSuite) TestUseLocalManifest_DigestInCacheWithoutContentType() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	c, err := libCache.New("memory")
	p.Require().NoError(err)
	p.Require().NoError(c.Save(ctx, manifestListKey(art.Repository, art), []byte(`{"schemaVersion":2}`)))
	p.ctr.(*controller).cache = c
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(nil, nil)
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(false, nil, errors.New("too many requests").WithCode(errors.RateLimitCode))

	_, man, err := p.ctr.UseLocalManifest(ctx, art, p.remote, p.proj)
	p.True(errors.IsRateLimitError(err))
	p.Nil(man)
}

func (p *proxyControllerTestSuite) TestLocalManifestExist() {
	ctx := context.Background()
	repo := "library/hello-world"
	p.local.On("GetManifest", mock.Anything, lib.ArtifactInfo{Repository: repo, Tag: "cached"}).Return(&artifact.Artifact{}, nil)
	p.local.On("GetManifest", mock.Anything, lib.ArtifactInfo{Repository: repo, Tag: "missing"}).Return(nil, nil)
	p.local.On("GetManifest", mock.Anything, lib.ArtifactInfo{Repository: repo, Tag: "failed"}).Return(nil, errors.New("database error"))

	p.True(p.ctr.LocalManifestExist(ctx, lib.ArtifactInfo{Repository: repo, Tag: "cached"}))
	p.False(p.ctr.LocalManifestExist(ctx, lib.ArtifactInfo{Repository: repo, Tag: "missing"}))
	p.False(p.ctr.LocalManifestExist(ctx, lib.ArtifactInfo{Repository: repo, Tag: "failed"}))
	p.remote.AssertNotCalled(p.T(), "ManifestExist", mock.Anything, mock.Anything)
}

type cacheHandlerMock struct {
	called chan lib.ArtifactInfo
}

func (h *cacheHandlerMock) CacheContent(_ context.Context, _ string, _ distribution.Manifest, art lib.ArtifactInfo, _ RemoteInterface, _ string) {
	h.called <- art
}

// prepareCachedManifestList caches a manifest list for the tag pull tests and returns the
// handler which receives the manifest list when it is pushed to local again
func (p *proxyControllerTestSuite) prepareCachedManifestList(repo, dig string) *cacheHandlerMock {
	ctx := context.Background()
	contentType := "application/vnd.docker.distribution.manifest.list.v2+json"
	content := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.docker.distribution.manifest.list.v2+json","manifests":[]}`)
	art := lib.ArtifactInfo{Repository: repo, Digest: dig}
	c, err := libCache.New("memory")
	p.Require().NoError(err)
	p.Require().NoError(c.Save(ctx, manifestListKey(repo, art), content))
	p.Require().NoError(c.Save(ctx, manifestListContentTypeKey(repo, art), contentType))
	handler := &cacheHandlerMock{called: make(chan lib.ArtifactInfo, 1)}
	ctr := p.ctr.(*controller)
	ctr.cache = c
	ctr.handlerRegistry = map[string]ManifestCacheHandler{contentType: handler}
	origin := copyContext
	copyContext = func(ctx context.Context) context.Context { return ctx }
	p.T().Cleanup(func() { copyContext = origin })
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(true, &distribution.Descriptor{Digest: digest.Digest(dig)}, nil)
	return handler
}

// The manifest list is cached but the tag is not in local, for example because the core was
// restarted before the manifest list was pushed: it is served from cache and pushed again
func (p *proxyControllerTestSuite) TestUseLocalManifestWithTag_RepushWhenNotTagged() {
	repo := "library/hello-world"
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	handler := p.prepareCachedManifestList(repo, dig)
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(nil, nil)

	result, man, err := p.ctr.UseLocalManifest(context.Background(), lib.ArtifactInfo{Repository: repo, Tag: "latest"}, p.remote, p.proj)
	p.Require().NoError(err)
	p.True(result)
	p.Require().NotNil(man)
	p.Equal(dig, man.Digest)
	select {
	case art := <-handler.called:
		p.Equal(lib.ArtifactInfo{Repository: repo, Tag: "latest", Digest: dig}, art)
	case <-time.After(5 * time.Second):
		p.Fail("the manifest list was not pushed to local again")
	}
}

// The tag points to an outdated artifact: the manifest list is pushed again
func (p *proxyControllerTestSuite) TestUseLocalManifestWithTag_RepushWhenTagOutdated() {
	repo := "library/hello-world"
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	handler := p.prepareCachedManifestList(repo, dig)
	outdated := &artifact.Artifact{}
	outdated.Digest = "sha256:92c7f9c92844bbbb5d0a101b22f7c2a7949e40f8ea90c8b3bc396879d95e899a"
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(outdated, nil)

	result, _, err := p.ctr.UseLocalManifest(context.Background(), lib.ArtifactInfo{Repository: repo, Tag: "latest"}, p.remote, p.proj)
	p.Require().NoError(err)
	p.True(result)
	select {
	case <-handler.called:
	case <-time.After(5 * time.Second):
		p.Fail("the manifest list was not pushed to local again")
	}
}

// The tag points to the local copy of the manifest list, either with the upstream digest or
// with the trimmed one: nothing is pushed
func (p *proxyControllerTestSuite) TestUseLocalManifestWithTag_NoRepushWhenTagged() {
	repo := "library/hello-world"
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	trimmedDig := "sha256:92c7f9c92844bbbb5d0a101b22f7c2a7949e40f8ea90c8b3bc396879d95e899a"
	for _, localDig := range []string{dig, trimmedDig} {
		p.SetupTest()
		handler := p.prepareCachedManifestList(repo, dig)
		p.Require().NoError(p.ctr.(*controller).cache.Save(context.Background(), trimmedManifestListKey(repo, dig), trimmedDig))
		tagged := &artifact.Artifact{}
		tagged.Digest = localDig
		p.local.On("GetManifest", mock.Anything, mock.Anything).Return(tagged, nil)

		result, man, err := p.ctr.UseLocalManifest(context.Background(), lib.ArtifactInfo{Repository: repo, Tag: "latest"}, p.remote, p.proj)
		p.Require().NoError(err)
		p.True(result)
		p.Require().NotNil(man)
		select {
		case <-handler.called:
			p.Failf("unexpected push", "the manifest list tagged with %v was pushed to local again", localDig)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (p *proxyControllerTestSuite) TestUseLocalManifestWithTag_True() {
	ctx := context.Background()
	art := lib.ArtifactInfo{Repository: "library/hello-world", Tag: "latest"}
	desc := &distribution.Descriptor{}
	// Set up project with ProxyCacheLocalOnNotFound enabled
	proj := &proModels.Project{
		RegistryID: 1,
		Metadata:   map[string]string{proModels.ProMetaProxyCacheLocalOnNotFound: "true"},
	}
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(&artifact.Artifact{}, nil)
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(false, desc, nil)
	result, _, err := p.ctr.UseLocalManifest(ctx, art, p.remote, proj)
	p.Assert().Nil(err)
	p.Assert().True(result)
}

func (p *proxyControllerTestSuite) TestUseLocalManifestWithTag_NotFoundWhenOptionDisabled() {
	ctx := context.Background()
	art := lib.ArtifactInfo{Repository: "library/hello-world", Tag: "latest"}
	desc := &distribution.Descriptor{}
	// Set up project without ProxyCacheLocalOnNotFound enabled
	proj := &proModels.Project{
		RegistryID: 1,
		Metadata:   map[string]string{},
	}
	p.local.On("GetManifest", mock.Anything, mock.Anything).Return(&artifact.Artifact{}, nil)
	p.remote.On("ManifestExist", mock.Anything, mock.Anything).Return(false, desc, nil)
	result, _, err := p.ctr.UseLocalManifest(ctx, art, p.remote, proj)
	p.Assert().NotNil(err)
	p.Assert().False(result)
}

func (p *proxyControllerTestSuite) TestUseLocalBlob_True() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	p.local.On("BlobExist", mock.Anything, mock.Anything).Return(true, nil)
	result := p.ctr.UseLocalBlob(ctx, art)
	p.Assert().True(result)
}

func (p *proxyControllerTestSuite) TestUseLocalBlob_False() {
	ctx := context.Background()
	dig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	art := lib.ArtifactInfo{Repository: "library/hello-world", Digest: dig}
	p.local.On("BlobExist", mock.Anything, mock.Anything).Return(false, nil)
	result := p.ctr.UseLocalBlob(ctx, art)
	p.Assert().False(result)
}

func TestProxyControllerTestSuite(t *testing.T) {
	suite.Run(t, &proxyControllerTestSuite{})
}

func TestProxyCacheRemoteRepo(t *testing.T) {
	cases := []struct {
		name string
		in   lib.ArtifactInfo
		want string
	}{
		{
			name: `normal test`,
			in:   lib.ArtifactInfo{ProjectName: "dockerhub_proxy", Repository: "dockerhub_proxy/firstfloor/hello-world"},
			want: "firstfloor/hello-world",
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got := GetRemoteRepo(tt.in)
			if got != tt.want {
				t.Errorf(`(%v) = %v; want "%v"`, tt.in, got, tt.want)
			}
		})
	}
}
func TestGetRef(t *testing.T) {
	cases := []struct {
		name string
		in   lib.ArtifactInfo
		want string
	}{
		{
			name: `normal`,
			in:   lib.ArtifactInfo{Repository: "hello-world", Tag: "latest", Digest: "sha256:aabbcc"},
			want: "sha256:aabbcc",
		},
		{
			name: `digest_only`,
			in:   lib.ArtifactInfo{Repository: "hello-world", Tag: "", Digest: "sha256:aabbcc"},
			want: "sha256:aabbcc",
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got := getReference(tt.in)
			if got != tt.want {
				t.Errorf(`(%v) = %v; want "%v"`, tt.in, got, tt.want)
			}
		})
	}
}
