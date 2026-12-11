package service

import (
	"context"
	"strings"
	"sync"

	"github.com/guohuiyuan/music-lib/model"
)

// ContextSearchFunc is the aggregation-friendly form of a provider song
// search. Implementations should stop and return ctx.Err() as soon as ctx is
// canceled so a disconnected client cannot leave work running.
type ContextSearchFunc func(ctx context.Context, keyword string) ([]model.Song, error)

// ContextPlaylistSearchFunc is the aggregation-friendly form of a playlist or
// album search.
type ContextPlaylistSearchFunc func(ctx context.Context, keyword string) ([]model.Playlist, error)

// ProviderOverrides replaces individual provider search capabilities for one
// source. It exists so tests can drive the real HTTP routes against
// controllable fake platforms without shipping a fake into the production
// path: the override registry starts empty, and production always resolves
// providers through music-lib. A nil field means "keep the real provider".
type ProviderOverrides struct {
	SearchSongs     ContextSearchFunc
	SearchPlaylists ContextPlaylistSearchFunc
	SearchAlbums    ContextPlaylistSearchFunc
	// Parse* override the single-link parsing path. Production leaves them
	// nil so link parsing keeps using music-lib exactly as before.
	ParseSong     func(link string) (*model.Song, error)
	ParsePlaylist func(link string) (*model.Playlist, []model.Song, error)
	ParseAlbum    func(link string) (*model.Playlist, []model.Song, error)
}

var (
	overridesMu       sync.RWMutex
	providerOverrides = make(map[string]ProviderOverrides)
)

// SetProviderOverrides installs overrides for a single source and returns a
// restore function. It is intended for tests; callers must invoke the restore
// function (typically via t.Cleanup) before the test finishes.
func SetProviderOverrides(source string, overrides ProviderOverrides) (restore func()) {
	source = normalizeSourceName(source)
	overridesMu.Lock()
	previous, existed := providerOverrides[source]
	providerOverrides[source] = overrides
	overridesMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			overridesMu.Lock()
			defer overridesMu.Unlock()
			if existed {
				providerOverrides[source] = previous
				return
			}
			delete(providerOverrides, source)
		})
	}
}

func getProviderOverrides(source string) (ProviderOverrides, bool) {
	source = normalizeSourceName(source)
	overridesMu.RLock()
	defer overridesMu.RUnlock()
	overrides, ok := providerOverrides[source]
	return overrides, ok
}

func normalizeSourceName(source string) string {
	return strings.ToLower(strings.TrimSpace(source))
}

// ParseSongFuncForSource resolves the single-link song parser.
func ParseSongFuncForSource(source string) func(link string) (*model.Song, error) {
	if overrides, ok := getProviderOverrides(source); ok && overrides.ParseSong != nil {
		return overrides.ParseSong
	}
	return GetParseFunc(source)
}

// ParsePlaylistFuncForSource resolves the single-link playlist parser.
func ParsePlaylistFuncForSource(source string) func(link string) (*model.Playlist, []model.Song, error) {
	if overrides, ok := getProviderOverrides(source); ok && overrides.ParsePlaylist != nil {
		return overrides.ParsePlaylist
	}
	return GetParsePlaylistFunc(source)
}

// ParseAlbumFuncForSource resolves the single-link album parser.
func ParseAlbumFuncForSource(source string) func(link string) (*model.Playlist, []model.Song, error) {
	if overrides, ok := getProviderOverrides(source); ok && overrides.ParseAlbum != nil {
		return overrides.ParseAlbum
	}
	return GetParseAlbumFunc(source)
}

// SongSearchFuncForSource resolves a context-aware song search. Overrides win
// when present; otherwise the music-lib provider is adapted. The adapter can
// only check for cancellation before the call because the underlying provider
// API has no context parameter.
func SongSearchFuncForSource(source string) ContextSearchFunc {
	if overrides, ok := getProviderOverrides(source); ok && overrides.SearchSongs != nil {
		return overrides.SearchSongs
	}
	legacy := GetSearchFunc(source)
	if legacy == nil {
		return nil
	}
	return func(ctx context.Context, keyword string) ([]model.Song, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return legacy(keyword)
	}
}

// PlaylistSearchFuncForSource resolves a context-aware playlist search.
func PlaylistSearchFuncForSource(source string) ContextPlaylistSearchFunc {
	if overrides, ok := getProviderOverrides(source); ok && overrides.SearchPlaylists != nil {
		return overrides.SearchPlaylists
	}
	legacy := GetPlaylistSearchFunc(source)
	if legacy == nil {
		return nil
	}
	return func(ctx context.Context, keyword string) ([]model.Playlist, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return legacy(keyword)
	}
}

// AlbumPlaylistSearchFuncForSource resolves a context-aware album search.
func AlbumPlaylistSearchFuncForSource(source string) ContextPlaylistSearchFunc {
	if overrides, ok := getProviderOverrides(source); ok && overrides.SearchAlbums != nil {
		return overrides.SearchAlbums
	}
	legacy := GetAlbumSearchFunc(source)
	if legacy == nil {
		return nil
	}
	return func(ctx context.Context, keyword string) ([]model.Playlist, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return legacy(keyword)
	}
}
