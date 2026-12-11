// RTMP session publisher methods

package main

import (
	"container/list"
	"crypto/subtle"
	"fmt"
)

// Starts sending to idle players
// Call only for publishers
func (s *RTMPSession) StartIdlePlayers() {
	s.publish_mutex.Lock()
	defer s.publish_mutex.Unlock()

	// Start idle players
	idlePlayers := s.server.GetIdlePlayers(s.channel)

	for i := 0; i < len(idlePlayers); i++ {
		if subtle.ConstantTimeCompare([]byte(s.key), []byte(idlePlayers[i].key)) == 1 {
			player := idlePlayers[i]

			LogRequest(player.id, player.ip, "PLAY START '"+player.channel+"'")

			player.SendMetadata(s.metaData, 0)
			player.SendAudioCodecHeader(s.audioCodec, s.aacSequenceHeader, 0)
			player.SendVideoCodecHeader(s.videoCodec, s.avcSequenceHeader, 0)

			if !player.gopPlayNo && s.rtmpGopCache.Len() > 0 {
				for t := s.rtmpGopCache.Front(); t != nil; t = t.Next() {
					chunks := t.Value
					switch x := chunks.(type) {
					case *RTMPPacket:
						player.SendCachePacket(x)
					}
				}
			}

			player.isPlaying = true
			player.isIdling = false

			if player.gopPlayClear {
				s.rtmpGopCache = list.New()
				s.gopCacheSize = 0
				s.gopCacheDisabled = true
			}
		} else {
			LogRequest(idlePlayers[i].id, idlePlayers[i].ip, "Error: Invalid stream key provided")
			idlePlayers[i].SendStatusMessage(s.playStreamId, "error", "NetStream.Play.BadName", "Invalid stream key provided")
			idlePlayers[i].Kill()
		}

	}
}

// Starts a specific player
// Call only for publishers
// player - The player session
func (s *RTMPSession) StartPlayer(player *RTMPSession) {
	s.publish_mutex.Lock()
	defer s.publish_mutex.Unlock()

	if !s.isPublishing {
		player.isPlaying = false
		player.isIdling = true
		LogRequest(player.id, player.ip, "PLAY IDLE '"+player.channel+"'")
		return
	}

	LogRequest(player.id, player.ip, "PLAY START '"+player.channel+"'")

	player.SendMetadata(s.metaData, 0)
	player.SendAudioCodecHeader(s.audioCodec, s.aacSequenceHeader, 0)
	player.SendVideoCodecHeader(s.videoCodec, s.avcSequenceHeader, 0)

	if !player.gopPlayNo && s.rtmpGopCache.Len() > 0 {
		for t := s.rtmpGopCache.Front(); t != nil; t = t.Next() {
			chunks := t.Value
			switch x := chunks.(type) {
			case *RTMPPacket:
				player.SendCachePacket(x)
			}
		}
	}

	player.isPlaying = true
	player.isIdling = false

	if player.gopPlayClear {
		s.rtmpGopCache = list.New()
		s.gopCacheSize = 0
		s.gopCacheDisabled = true
	}
}

// Resumes a player that was paused
// Call only for publishers
// player - The player session
func (s *RTMPSession) ResumePlayer(player *RTMPSession) {
	s.publish_mutex.Lock()
	defer s.publish_mutex.Unlock()

	player.SendAudioCodecHeader(s.audioCodec, s.aacSequenceHeader, s.clock)
	player.SendVideoCodecHeader(s.videoCodec, s.avcSequenceHeader, s.clock)
}

// Finishes a publishing session
// Call only for publishers
// isClose - True if it was closed due to a disconnection
func (s *RTMPSession) EndPublish(isClose bool) {
	s.publish_mutex.Lock()
	defer s.publish_mutex.Unlock()

	if !s.isPublishing {
		return
	}

	channel := s.channel
	key := s.key
	streamId := s.stream_id

	LogRequest(s.id, s.ip, "PUBLISH END '"+channel+"'")

	if !isClose {
		s.SendStatusMessage(s.publishStreamId, "status", "NetStream.Unpublish.Success", s.GetStreamPath()+" is now unpublished.")
	}

	// Notify the players before dropping the channel state
	players := s.server.GetPlayers(channel)

	for i := 0; i < len(players); i++ {
		players[i].isIdling = true
		players[i].isPlaying = false
		LogRequest(players[i].id, players[i].ip, "PLAY IDLE '"+players[i].channel+"'")
		players[i].SendStatusMessage(players[i].playStreamId, "status", "NetStream.Play.UnpublishNotify", "stream is now unpublished.")
		players[i].SendStreamStatus(STREAM_EOF, players[i].playStreamId)
	}

	// Release the channel. RemovePublisher only mutates the channel if this
	// session is still the current publisher, so a stale session can never
	// clear the state of a newer publisher on the same channel.
	s.server.RemovePublisher(channel, s.id)

	s.rtmpGopCache = list.New()
	s.gopCacheSize = 0

	s.isPublishing = false

	// Send the stop event exactly once, after the stream has really ended.
	// It runs in the background so a slow or unavailable callback server can
	// never block the connection from closing.
	s.sendStopEventOnce(channel, key, streamId)
}

// Sends the stop event at most once for this publishing session.
// The event is dispatched asynchronously; failures are only logged and never
// block or leak the channel state (which was already released).
func (s *RTMPSession) sendStopEventOnce(channel string, key string, streamId string) {
	s.mutex.Lock()

	if s.stopEventSent {
		s.mutex.Unlock()
		return
	}

	s.stopEventSent = true
	s.mutex.Unlock()

	go func() {
		defer func() {
			if err := recover(); err != nil {
				LogError(fmt.Errorf("panic sending stop event for channel '%s': %v", channel, err))
			}
		}()

		if s.server.websocketControlConnection != nil {
			if s.server.websocketControlConnection.PublishEnd(channel, streamId) {
				LogDebugSession(s.id, s.ip, "Stop event sent")
			} else {
				LogDebugSession(s.id, s.ip, "Could not send stop event")
			}
		} else {
			if s.SendStopCallback(channel, key, streamId) {
				LogDebugSession(s.id, s.ip, "Stop event sent")
			} else {
				LogDebugSession(s.id, s.ip, "Could not send stop event")
			}
		}
	}()
}

// Sets the clock for a publishing session
// clock - The value of the clock
func (s *RTMPSession) SetClock(clock int64) {
	s.publish_mutex.Lock()
	defer s.publish_mutex.Unlock()

	s.clock = clock
}

// Sets the stream metadata that is being publishing
// metaData - The metadata
func (s *RTMPSession) SetMetaData(metaData []byte) {
	s.publish_mutex.Lock()
	defer s.publish_mutex.Unlock()

	if !s.isPublishing {
		return
	}

	s.metaData = metaData

	players := s.server.GetPlayers(s.channel)

	for i := 0; i < len(players); i++ {
		players[i].SendMetadata(metaData, 0)
	}
}
