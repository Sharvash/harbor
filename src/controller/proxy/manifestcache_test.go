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
	"fmt"
	"testing"

	"github.com/docker/distribution"
	"github.com/docker/distribution/manifest"
	"github.com/docker/distribution/manifest/manifestlist"
	"github.com/docker/distribution/manifest/schema2"
	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/suite"

	"github.com/goharbor/harbor/src/controller/artifact"
	"github.com/goharbor/harbor/src/lib"
	libCache "github.com/goharbor/harbor/src/lib/cache"
	_ "github.com/goharbor/harbor/src/lib/cache/memory"
	"github.com/goharbor/harbor/src/testing/mock"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

const ociManifest = `{ 
	"schemaVersion": 2,
	"mediaType": "application/vnd.oci.image.manifest.v1+json",
	"config": {
			"mediaType": "application/vnd.example.config.v1+json",
			"digest": "sha256:5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03",
			"size": 123
	},
	"layers": [
			{
				"mediaType": "application/vnd.example.data.v1.tar+gzip",
				"digest": "sha256:e258d248fda94c63753607f7c4494ee0fcbe92f1a76bfdac795c9d84101eb317",
				"size": 1234
			}
	],
	"annotations": {
			"com.example.key1": "value1"
	}
}`

type CacheTestSuite struct {
	suite.Suite
	mCache     *ManifestCache
	mListCache *ManifestListCache
	local      localInterfaceMock
}

func (suite *CacheTestSuite) SetupSuite() {
	// do not wait between the checks of the manifest dependencies
	sleepIntervalSec = 0
	suite.local = localInterfaceMock{}
	suite.mListCache = &ManifestListCache{local: &suite.local}
	suite.mCache = &ManifestCache{local: &suite.local}
}

func (suite *CacheTestSuite) TearDownSuite() {
}
func (suite *CacheTestSuite) TestUpdateManifestList() {
	ctx := context.Background()
	amdDig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	armDig := "sha256:92c7f9c92844bbbb5d0a101b22f7c2a7949e40f8ea90c8b3bc396879d95e899a"
	manifestList := manifestlist.ManifestList{
		Versioned: manifest.Versioned{
			SchemaVersion: 2,
			MediaType:     manifestlist.MediaTypeManifestList,
		},
		Manifests: []manifestlist.ManifestDescriptor{
			{
				Descriptor: distribution.Descriptor{
					Digest:    digest.Digest(amdDig),
					Size:      3253,
					MediaType: schema2.MediaTypeManifest,
				},
				Platform: manifestlist.PlatformSpec{
					Architecture: "amd64",
					OS:           "linux",
				},
			}, {
				Descriptor: distribution.Descriptor{
					Digest:    digest.Digest(armDig),
					Size:      3253,
					MediaType: schema2.MediaTypeManifest,
				},
				Platform: manifestlist.PlatformSpec{
					Architecture: "arm",
					OS:           "linux",
				},
			},
		},
	}
	manList := &manifestlist.DeserializedManifestList{
		ManifestList: manifestList,
	}
	artInfo1 := lib.ArtifactInfo{
		Repository: "library/hello-world",
		Digest:     amdDig,
		Tag:        "",
	}
	ar := &artifact.Artifact{}
	suite.local.On("GetManifest", ctx, artInfo1).Return(ar, nil)
	suite.local.On("GetManifest", ctx, mock.Anything).Return(nil, nil)

	newMan, err := suite.mListCache.updateManifestList(ctx, "library/hello-world", manList)
	suite.Require().Nil(err)
	suite.Assert().Equal(len(newMan.References()), 1)
}

func (suite *CacheTestSuite) TestPushManifestList() {
	ctx := context.Background()
	amdDig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	armDig := "sha256:92c7f9c92844bbbb5d0a101b22f7c2a7949e40f8ea90c8b3bc396879d95e899a"
	manifestList := manifestlist.ManifestList{
		Versioned: manifest.Versioned{
			SchemaVersion: 2,
			MediaType:     manifestlist.MediaTypeManifestList,
		},
		Manifests: []manifestlist.ManifestDescriptor{
			{
				Descriptor: distribution.Descriptor{
					Digest:    digest.Digest(amdDig),
					Size:      3253,
					MediaType: schema2.MediaTypeManifest,
				},
				Platform: manifestlist.PlatformSpec{
					Architecture: "amd64",
					OS:           "linux",
				},
			}, {
				Descriptor: distribution.Descriptor{
					Digest:    digest.Digest(armDig),
					Size:      3253,
					MediaType: schema2.MediaTypeManifest,
				},
				Platform: manifestlist.PlatformSpec{
					Architecture: "arm",
					OS:           "linux",
				},
			},
		},
	}
	manList := &manifestlist.DeserializedManifestList{
		ManifestList: manifestList,
	}
	repo := "library/hello-world"
	artInfo1 := lib.ArtifactInfo{
		Repository: repo,
		Digest:     amdDig,
		Tag:        "",
	}
	ar := &artifact.Artifact{}
	_, payload, err := manList.Payload()
	suite.Nil(err)
	originDigest := digest.FromBytes(payload)

	suite.local.On("GetManifest", ctx, artInfo1).Return(ar, nil)
	suite.local.On("GetManifest", ctx, mock.Anything).Return(nil, nil)

	suite.local.On("PushManifest", repo, originDigest, mock.Anything).Return(fmt.Errorf("wrong digest"))
	suite.local.On("PushManifest", repo, mock.Anything, mock.Anything).Return(nil)
	suite.local.On("UpdatePullTime", ctx, mock.Anything).Return(nil)

	err = suite.mListCache.push(ctx, lib.ArtifactInfo{Repository: repo, Digest: string(originDigest)}, manList)
	suite.Require().Nil(err)
}

// newTestManifestList returns a manifest list with two platforms and the digests of its manifests
func newTestManifestList() (*manifestlist.DeserializedManifestList, string, string) {
	amdDig := "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b"
	armDig := "sha256:92c7f9c92844bbbb5d0a101b22f7c2a7949e40f8ea90c8b3bc396879d95e899a"
	descriptors := []manifestlist.ManifestDescriptor{
		{
			Descriptor: distribution.Descriptor{Digest: digest.Digest(amdDig), Size: 3253, MediaType: schema2.MediaTypeManifest},
			Platform:   manifestlist.PlatformSpec{Architecture: "amd64", OS: "linux"},
		}, {
			Descriptor: distribution.Descriptor{Digest: digest.Digest(armDig), Size: 3253, MediaType: schema2.MediaTypeManifest},
			Platform:   manifestlist.PlatformSpec{Architecture: "arm", OS: "linux"},
		},
	}
	manList, err := manifestlist.FromDescriptors(descriptors)
	if err != nil {
		panic(err)
	}
	return manList, amdDig, armDig
}

// When pulling by tag only one platform is cached, so the manifest list pushed to local is trimmed
// and its digest differs from the upstream one. The trimmed digest must be cached with the upstream
// digest as the key and the trimmed manifest list must be tagged.
func (suite *CacheTestSuite) TestPushManifestListByTag() {
	repo := "library/hello-world"
	// the artifact info in the context is the one of the client request, it has no digest
	ctx := lib.WithArtifactInfo(context.Background(), lib.ArtifactInfo{Repository: repo, Tag: "latest"})
	manList, amdDig, _ := newTestManifestList()
	_, payload, err := manList.Payload()
	suite.Require().NoError(err)
	originDigest := string(digest.FromBytes(payload))

	trimmed, err := manifestlist.FromDescriptors(manList.Manifests[:1])
	suite.Require().NoError(err)
	_, trimmedPayload, err := trimmed.Payload()
	suite.Require().NoError(err)
	trimmedDigest := string(digest.FromBytes(trimmedPayload))
	suite.Require().NotEqual(originDigest, trimmedDigest)

	local := &localInterfaceMock{}
	defer local.AssertExpectations(suite.T())
	cache, err := libCache.New("memory")
	suite.Require().NoError(err)
	mListCache := &ManifestListCache{local: local, cache: cache}

	local.On("GetManifest", ctx, lib.ArtifactInfo{Repository: repo, Digest: amdDig}).Return(&artifact.Artifact{}, nil)
	local.On("GetManifest", ctx, mock.Anything).Return(nil, nil)
	local.On("PushManifest", repo, trimmedDigest, mock.Anything).Once().Return(nil)
	local.On("PushManifest", repo, "latest", mock.Anything).Once().Return(nil)
	local.On("UpdatePullTime", ctx, lib.ArtifactInfo{Repository: repo, Digest: trimmedDigest, Tag: "latest"}).Once().Return(nil)

	err = mListCache.push(ctx, lib.ArtifactInfo{Repository: repo, Digest: originDigest, Tag: "latest"}, manList)
	suite.Require().NoError(err)

	var cached string
	suite.Require().NoError(cache.Fetch(ctx, trimmedManifestListKey(repo, originDigest), &cached))
	suite.Equal(trimmedDigest, cached)
	suite.False(cache.Contains(ctx, trimmedManifestListKey(repo, "")), "the trimmed digest must not be cached with an empty upstream digest")
}

// The same manifest list can be cached in several repositories with different platforms, so the
// trimmed digest of one repository must not replace the trimmed digest of another one
func (suite *CacheTestSuite) TestPushManifestListSameDigestInTwoRepositories() {
	ctx := context.Background()
	manList, amdDig, armDig := newTestManifestList()
	_, payload, err := manList.Payload()
	suite.Require().NoError(err)
	originDigest := string(digest.FromBytes(payload))
	cache, err := libCache.New("memory")
	suite.Require().NoError(err)

	trimmedDigests := map[string]string{}
	for repo, platform := range map[string]string{"dockerhub/library/python": amdDig, "ecr-public/docker/library/python": armDig} {
		local := &localInterfaceMock{}
		local.On("GetManifest", ctx, lib.ArtifactInfo{Repository: repo, Digest: platform}).Return(&artifact.Artifact{}, nil)
		local.On("GetManifest", ctx, mock.Anything).Return(nil, nil)
		local.On("PushManifest", repo, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			if ref := args.String(1); ref != "latest" {
				trimmedDigests[repo] = ref
			}
		}).Return(nil)
		local.On("UpdatePullTime", ctx, mock.Anything).Return(nil)
		mListCache := &ManifestListCache{local: local, cache: cache}
		suite.Require().NoError(mListCache.push(ctx, lib.ArtifactInfo{Repository: repo, Digest: originDigest, Tag: "latest"}, manList))
	}

	suite.Require().Len(trimmedDigests, 2)
	for repo, expected := range trimmedDigests {
		var cached string
		suite.Require().NoError(cache.Fetch(ctx, trimmedManifestListKey(repo, originDigest), &cached))
		suite.Equal(expected, cached, repo)
	}
}

// A client may request only the manifest list and never pull a platform, it is not an error
func (suite *CacheTestSuite) TestPushManifestListWithoutPulledPlatforms() {
	repo := "library/hello-world"
	ctx := context.Background()
	manList, _, _ := newTestManifestList()
	local := &localInterfaceMock{}
	local.On("GetManifest", ctx, mock.Anything).Return(nil, nil)
	cache, err := libCache.New("memory")
	suite.Require().NoError(err)
	mListCache := &ManifestListCache{local: local, cache: cache}

	err = mListCache.push(ctx, lib.ArtifactInfo{Repository: repo, Digest: "sha256:1a9ec845ee94c202b2d5da74a24f0ed2058318bfa9879fa541efaecba272e86b", Tag: "latest"}, manList)
	suite.Require().NoError(err)
	local.AssertNotCalled(suite.T(), "PushManifest", mock.Anything, mock.Anything, mock.Anything)
}

// When the manifest list is already in local with the same digest and tag, nothing is pushed
func (suite *CacheTestSuite) TestPushManifestListByTagAlreadyTagged() {
	repo := "library/hello-world"
	ctx := context.Background()
	manList, amdDig, armDig := newTestManifestList()
	_, payload, err := manList.Payload()
	suite.Require().NoError(err)
	originDigest := string(digest.FromBytes(payload))

	local := &localInterfaceMock{}
	defer local.AssertExpectations(suite.T())
	mListCache := &ManifestListCache{local: local}

	local.On("GetManifest", ctx, lib.ArtifactInfo{Repository: repo, Digest: amdDig}).Return(&artifact.Artifact{}, nil)
	local.On("GetManifest", ctx, lib.ArtifactInfo{Repository: repo, Digest: armDig}).Return(&artifact.Artifact{}, nil)
	existing := &artifact.Artifact{}
	existing.Digest = originDigest
	local.On("GetManifest", ctx, lib.ArtifactInfo{Repository: repo, Digest: originDigest}).Return(existing, nil)
	local.On("GetManifest", ctx, lib.ArtifactInfo{Repository: repo, Tag: "latest"}).Return(existing, nil)
	local.On("UpdatePullTime", ctx, mock.Anything).Once().Return(nil)

	err = mListCache.push(ctx, lib.ArtifactInfo{Repository: repo, Digest: originDigest, Tag: "latest"}, manList)
	suite.Require().NoError(err)
	local.AssertNotCalled(suite.T(), "PushManifest", mock.Anything, mock.Anything, mock.Anything)
}

func (suite *CacheTestSuite) TestManifestCache_CacheContent() {
	defer suite.local.AssertExpectations(suite.T())

	manifest := ociManifest
	man, desc, err := distribution.UnmarshalManifest(v1.MediaTypeImageManifest, []byte(manifest))
	suite.Require().NoError(err)

	ctx := context.Background()
	repo := "library/hello-world"

	artInfo := lib.ArtifactInfo{
		Repository: repo,
		Digest:     string(desc.Digest),
		Tag:        "latest",
	}

	suite.local.On("CheckDependencies", ctx, artInfo.Repository, man).Once().Return([]distribution.Descriptor{})
	suite.local.On("PushManifest", artInfo.Repository, artInfo.Digest, man).Once().Return(nil)
	suite.local.On("PushManifest", artInfo.Repository, artInfo.Tag, man).Once().Return(nil)

	suite.mCache.CacheContent(ctx, repo, man, artInfo, nil, "")
}

func (suite *CacheTestSuite) TestManifestCache_push_succeeds() {
	defer suite.local.AssertExpectations(suite.T())

	manifest := ociManifest
	man, desc, err := distribution.UnmarshalManifest(v1.MediaTypeImageManifest, []byte(manifest))
	suite.Require().NoError(err)

	repo := "library/hello-world"

	artInfo := lib.ArtifactInfo{
		Repository: repo,
		Digest:     string(desc.Digest),
		Tag:        "latest",
	}

	suite.local.On("PushManifest", artInfo.Repository, artInfo.Digest, man).Once().Return(nil)
	suite.local.On("PushManifest", artInfo.Repository, artInfo.Tag, man).Once().Return(nil)

	err = suite.mCache.push(artInfo, man)
	suite.Assert().NoError(err)
}

func (suite *CacheTestSuite) TestManifestCache_push_fails() {
	defer suite.local.AssertExpectations(suite.T())

	manifest := ociManifest
	man, desc, err := distribution.UnmarshalManifest(v1.MediaTypeImageManifest, []byte(manifest))
	suite.Require().NoError(err)

	repo := "library/hello-world"

	artInfo := lib.ArtifactInfo{
		Repository: repo,
		Digest:     string(desc.Digest),
		Tag:        "latest",
	}

	digestErr := fmt.Errorf("error during manifest push referencing digest")
	tagErr := fmt.Errorf("error during manifest push referencing tag")
	suite.local.On("PushManifest", artInfo.Repository, artInfo.Digest, man).Once().Return(digestErr)
	suite.local.On("PushManifest", artInfo.Repository, artInfo.Tag, man).Once().Return(tagErr)

	err = suite.mCache.push(artInfo, man)
	suite.Assert().Error(err)
	wrappedErr, isWrappedErr := err.(interface{ Unwrap() []error })
	suite.Assert().True(isWrappedErr)
	errs := wrappedErr.Unwrap()
	suite.Assert().Len(errs, 2)
	suite.Assert().Contains(errs, digestErr)
	suite.Assert().Contains(errs, tagErr)
}

func TestCacheTestSuite(t *testing.T) {
	suite.Run(t, &CacheTestSuite{})
}
