package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guohuiyuan/go-music-api/service"
	"github.com/guohuiyuan/music-lib/model"
)

type searchResponse struct {
	Code int `json:"code"`
	Data struct {
		Type    string             `json:"type"`
		Keyword string             `json:"keyword"`
		Songs   []model.Song       `json:"songs"`
		Sources []sourceReportJSON `json:"sources"`
		Partial bool               `json:"partial"`
	} `json:"data"`
}

type sourceReportJSON struct {
	Source string `json:"source"`
	Status string `json:"status"`
	Count  int    `json:"count"`
	Error  string `json:"error,omitempty"`
}

func fakeSongs(source string, count int) ([]model.Song, error) {
	songs := make([]model.Song, count)
	for i := range songs {
		songs[i] = model.Song{
			ID:     fmt.Sprintf("%s-%d", source, i),
			Name:   fmt.Sprintf("%s track %d", source, i),
			Artist: source,
			Source: source,
		}
	}
	return songs, nil
}

// installFakeSource overrides one source's song search for the duration of the
// test. fake providers are only ever reachable through this registry, which is
// empty in production.
func installFakeSource(t *testing.T, source string, fn service.ContextSearchFunc) {
	t.Helper()
	restore := service.SetProviderOverrides(source, service.ProviderOverrides{SearchSongs: fn})
	t.Cleanup(restore)
}

func doSearch(t *testing.T, path string, ctx context.Context) (*httptest.ResponseRecorder, searchResponse) {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	if ctx != nil {
		request = request.WithContext(ctx)
	}
	SetupRouter().ServeHTTP(recorder, request)

	var parsed searchResponse
	if recorder.Code == http.StatusOK {
		if err := json.Unmarshal(recorder.Body.Bytes(), &parsed); err != nil {
			t.Fatalf("decode response %q: %v", recorder.Body.String(), err)
		}
	}
	return recorder, parsed
}

func statusBySource(response searchResponse) map[string]string {
	result := make(map[string]string, len(response.Data.Sources))
	for _, report := range response.Data.Sources {
		result[report.Source] = report.Status
	}
	return result
}

func TestSearchReturnsFastSourceWithoutWaitingForSlowSource(t *testing.T) {
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return fakeSongs("netease", 2)
	})

	release := make(chan struct{})
	defer close(release)
	installFakeSource(t, "qq", func(ctx context.Context, keyword string) ([]model.Song, error) {
		select {
		case <-release:
			return fakeSongs("qq", 5)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	start := time.Now()
	recorder, response := doSearch(t, "/api/v1/music/search?q=test&sources=netease&sources=qq", nil)
	elapsed := time.Since(start)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if elapsed > 2*time.Second {
		t.Fatalf("slow platform held the response for %s", elapsed)
	}
	if len(response.Data.Songs) != 2 {
		t.Fatalf("expected fast source songs only, got %d", len(response.Data.Songs))
	}
	for _, song := range response.Data.Songs {
		if song.Source != "netease" {
			t.Fatalf("unexpected song from %s in response", song.Source)
		}
	}
	statuses := statusBySource(response)
	if statuses["netease"] != string(service.SourceStatusSuccess) {
		t.Fatalf("netease status = %q", statuses["netease"])
	}
	if statuses["qq"] != string(service.SourceStatusTimeout) {
		t.Fatalf("qq status = %q, want timeout", statuses["qq"])
	}
	if !response.Data.Partial {
		t.Fatal("expected partial=true")
	}
}

func TestSearchFailureOfOneSourceDoesNotFailRequest(t *testing.T) {
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return fakeSongs("netease", 1)
	})
	installFakeSource(t, "qq", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return nil, errors.New("upstream 502")
	})
	installFakeSource(t, "kugou", func(ctx context.Context, keyword string) ([]model.Song, error) {
		panic("broken provider")
	})

	recorder, response := doSearch(t, "/api/v1/music/search?q=test&sources=netease&sources=qq&sources=kugou", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if len(response.Data.Songs) != 1 {
		t.Fatalf("successful source lost its songs: %+v", response.Data.Songs)
	}
	statuses := statusBySource(response)
	if statuses["qq"] != string(service.SourceStatusFailed) || statuses["kugou"] != string(service.SourceStatusFailed) {
		t.Fatalf("failure statuses not reported: %+v", statuses)
	}
}

func TestSearchCompatAndStandardRoutesAgree(t *testing.T) {
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return fakeSongs("netease", 2)
	})
	installFakeSource(t, "qq", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return nil, errors.New("down")
	})

	standard, standardResponse := doSearch(t, "/api/v1/music/search?q=abc&sources=netease&sources=qq", nil)
	compat, compatResponse := doSearch(t, "/music/search?q=abc&sources=netease&sources=qq", nil)

	if standard.Code != http.StatusOK || compat.Code != http.StatusOK {
		t.Fatalf("status standard=%d compat=%d", standard.Code, compat.Code)
	}
	if fmt.Sprint(statusBySource(standardResponse)) != fmt.Sprint(statusBySource(compatResponse)) {
		t.Fatalf("source partitions differ: standard=%v compat=%v",
			statusBySource(standardResponse), statusBySource(compatResponse))
	}
	if len(standardResponse.Data.Songs) != len(compatResponse.Data.Songs) {
		t.Fatalf("song counts differ: standard=%d compat=%d",
			len(standardResponse.Data.Songs), len(compatResponse.Data.Songs))
	}
	for i := range standardResponse.Data.Songs {
		if standardResponse.Data.Songs[i].ID != compatResponse.Data.Songs[i].ID {
			t.Fatalf("song ownership differs at %d", i)
		}
	}
}

func TestRapidResubmissionOnlyReturnsLatestRequest(t *testing.T) {
	// The first keyword is slow; the second is immediate. With a client id the
	// server must cancel the first and only surface the latest request's data.
	firstStarted := make(chan struct{})
	var once sync.Once
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		if keyword == "first" {
			once.Do(func() { close(firstStarted) })
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return fakeSongs("first", 9)
			}
		}
		return fakeSongs(keyword, 1)
	})

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		defer close(firstDone)
		recorder, _ := doSearch(t, "/api/v1/music/search?q=first&sources=netease&client_id=tab-1", nil)
		firstDone <- recorder
	}()

	<-firstStarted
	start := time.Now()
	_, latest := doSearch(t, "/api/v1/music/search?q=second&sources=netease&client_id=tab-1", nil)
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("latest request waited %s for the superseded one", elapsed)
	}
	if len(latest.Data.Songs) != 1 || latest.Data.Songs[0].Name != "second track 0" {
		t.Fatalf("latest response contained stale data: %+v", latest.Data.Songs)
	}

	select {
	case first := <-firstDone:
		// The stale request must not smuggle its old items into the client.
		if first != nil && strings.Contains(first.Body.String(), "first track") {
			t.Fatalf("superseded response carried stale songs: %s", first.Body.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("superseded request never returned")
	}
}

func TestClientDisconnectStopsServerWork(t *testing.T) {
	var canceled atomic.Bool
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		<-ctx.Done()
		canceled.Store(true)
		return nil, ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	doSearch(t, "/api/v1/music/search?q=abc&sources=netease", ctx)
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("server kept working %s after disconnect", elapsed)
	}
	// The handler returns as soon as the aggregation observes cancellation,
	// which can be a hair before the worker goroutine records the flag.
	deadline := time.Now().Add(time.Second)
	for !canceled.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !canceled.Load() {
		t.Fatal("provider was not told to stop after disconnect")
	}
}

func TestConcurrentSearchesDoNotLeakResultsAcrossRequests(t *testing.T) {
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		songs, err := fakeSongs("netease", 3)
		for i := range songs {
			songs[i].Name = keyword
		}
		return songs, err
	})

	var wg sync.WaitGroup
	var mismatches atomic.Int32
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			keyword := fmt.Sprintf("kw-%d", i)
			recorder, response := doSearch(t, "/api/v1/music/search?q="+keyword+"&sources=netease", nil)
			if recorder.Code != http.StatusOK {
				mismatches.Add(1)
				return
			}
			for _, song := range response.Data.Songs {
				if song.Name != keyword {
					mismatches.Add(1)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	if mismatches.Load() != 0 {
		t.Fatalf("%d concurrent responses carried foreign data", mismatches.Load())
	}
}

func TestSearchAllSourcesFailedStillReturns200(t *testing.T) {
	// Failing platforms must never turn the aggregate request into a 5xx;
	// the failure is reported per source instead.
	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return nil, errors.New("upstream down")
	})
	installFakeSource(t, "qq", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return nil, errors.New("upstream down")
	})

	recorder, response := doSearch(t, "/api/v1/music/search?q=test&sources=netease&sources=qq", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	statuses := statusBySource(response)
	if statuses["netease"] != string(service.SourceStatusFailed) ||
		statuses["qq"] != string(service.SourceStatusFailed) {
		t.Fatalf("failure statuses not reported: %+v", statuses)
	}
}

func TestShareLinkParsingStillUsesSingleSource(t *testing.T) {
	// A share link must not fan out across sources; it is resolved by the
	// detected source only, through the unchanged single-source parse path.
	var searchCalls atomic.Int32
	restore := service.SetProviderOverrides("netease", service.ProviderOverrides{
		SearchSongs: func(ctx context.Context, keyword string) ([]model.Song, error) {
			searchCalls.Add(1)
			return fakeSongs("netease", 1)
		},
		ParseSong: func(link string) (*model.Song, error) {
			return &model.Song{ID: "1", Name: "parsed", Source: "netease"}, nil
		},
	})
	t.Cleanup(restore)

	recorder, response := doSearch(t, "/api/v1/music/search?q=https%3A%2F%2Fmusic.163.com%2Fsong%3Fid%3D1", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if searchCalls.Load() != 0 {
		t.Fatalf("share link triggered multi-source search %d times", searchCalls.Load())
	}
	if len(response.Data.Songs) != 1 || response.Data.Songs[0].Name != "parsed" {
		t.Fatalf("share link should return the parsed single song, got %+v", response.Data.Songs)
	}
	// Link parsing must not include aggregation-only metadata.
	if response.Data.Sources != nil {
		t.Fatalf("share link response should not report aggregated sources: %+v", response.Data.Sources)
	}
}

func TestPlaylistAndAlbumSearchAggregate(t *testing.T) {
	restore := service.SetProviderOverrides("netease", service.ProviderOverrides{
		SearchPlaylists: func(ctx context.Context, keyword string) ([]model.Playlist, error) {
			return []model.Playlist{{ID: "p1", Name: keyword}}, nil
		},
		SearchAlbums: func(ctx context.Context, keyword string) ([]model.Playlist, error) {
			return []model.Playlist{{ID: "a1", Name: keyword}}, nil
		},
	})
	t.Cleanup(restore)

	type typedResponse struct {
		Data struct {
			Type      string           `json:"type"`
			Playlists []model.Playlist `json:"playlists"`
			Albums    []model.Playlist `json:"albums"`
			Sources   []struct {
				Source string `json:"source"`
				Status string `json:"status"`
			} `json:"sources"`
		} `json:"data"`
	}

	playlistRecorder, _ := doSearch(t, "/api/v1/music/search?q=x&type=playlist&sources=netease", nil)
	if playlistRecorder.Code != http.StatusOK {
		t.Fatalf("playlist status = %d, body = %s", playlistRecorder.Code, playlistRecorder.Body.String())
	}
	var playlistBody typedResponse
	if err := json.Unmarshal(playlistRecorder.Body.Bytes(), &playlistBody); err != nil {
		t.Fatalf("decode playlist response: %v", err)
	}
	if playlistBody.Data.Type != "playlist" || len(playlistBody.Data.Playlists) != 1 {
		t.Fatalf("playlist search did not aggregate: %+v", playlistBody.Data)
	}
	if playlistBody.Data.Playlists[0].Source != "netease" {
		t.Fatalf("playlist source not stamped: %+v", playlistBody.Data.Playlists[0])
	}
	if len(playlistBody.Data.Sources) != 1 || playlistBody.Data.Sources[0].Status != string(service.SourceStatusSuccess) {
		t.Fatalf("playlist source report missing: %+v", playlistBody.Data.Sources)
	}

	albumRecorder, _ := doSearch(t, "/music/search?q=x&type=album&sources=netease", nil)
	if albumRecorder.Code != http.StatusOK {
		t.Fatalf("album status = %d, body = %s", albumRecorder.Code, albumRecorder.Body.String())
	}
	var albumBody typedResponse
	if err := json.Unmarshal(albumRecorder.Body.Bytes(), &albumBody); err != nil {
		t.Fatalf("decode album response: %v", err)
	}
	if albumBody.Data.Type != "album" || len(albumBody.Data.Albums) != 1 || albumBody.Data.Albums[0].ID != "a1" {
		t.Fatalf("album search did not aggregate: %+v", albumBody.Data)
	}
	if albumBody.Data.Albums[0].Source != "netease" {
		t.Fatalf("album source not stamped: %+v", albumBody.Data.Albums[0])
	}
}
