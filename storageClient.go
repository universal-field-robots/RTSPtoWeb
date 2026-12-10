package main

import (
	"time"

	"github.com/universal-field-robots/vdk/av"
)

//ClientAdd Add New Client to Translations
func (obj *StorageST) ClientAdd(streamID string, channelID string, mode int) (string, chan *av.Packet, chan *[]byte, error) {
	obj.mutex.Lock()
	defer obj.mutex.Unlock()
	streamTmp, ok := obj.Streams[streamID]
	if !ok {
		return "", nil, nil, ErrorStreamNotFound
	}
	//Generate UUID client
	cid, err := generateUUID()
	if err != nil {
		return "", nil, nil, err
	}
	chAV := make(chan *av.Packet, 2000)
	chRTP := make(chan *[]byte, 2000)
	channelTmp, ok := streamTmp.Channels[channelID]
	if !ok {
		return "", nil, nil, ErrorStreamNotFound
	}

	channelTmp.clients[cid] = ClientST{mode: mode, outgoingAVPacket: chAV, outgoingRTPPacket: chRTP, signals: make(chan int, 100)}
	channelTmp.ack = time.Now()
	streamTmp.Channels[channelID] = channelTmp
	obj.Streams[streamID] = streamTmp
	return cid, chAV, chRTP, nil

}

//ClientDelete Delete Client
func (obj *StorageST) ClientDelete(streamID string, cid string, channelID string) {
	obj.mutex.Lock()
	defer obj.mutex.Unlock()
	streamTmp, ok := obj.Streams[streamID]
	if !ok {
		return
	}
	channelTmp, ok := streamTmp.Channels[channelID]
	if !ok {
		return
	}
	delete(channelTmp.clients, cid)
	// Tell a running on-demand stream that its last viewer has left, so it
	// stops on_demand_timeout from now rather than at its next periodic check.
	if channelTmp.OnDemand && channelTmp.runLock && len(channelTmp.clients) == 0 {
		select {
		case channelTmp.signals <- SignalStreamClient:
		default:
		}
	}
}

// defaultOnDemandTimeout is how long an on-demand stream keeps pulling from
// the camera after its last viewer leaves, when on_demand_timeout is not set.
const defaultOnDemandTimeout = 5 * time.Second

// OnDemandTimeoutDuration returns the channel's on-demand idle timeout.
func (ch ChannelST) OnDemandTimeoutDuration() time.Duration {
	if ch.OnDemandTimeout > 0 {
		return time.Duration(ch.OnDemandTimeout) * time.Second
	}
	return defaultOnDemandTimeout
}

// ClientIdle reports whether a channel has had no viewers for at least d:
// no attached WebRTC, MSE or RTSP clients, and no HLS or API request
// (both refresh ack) within d. ack is also refreshed by every packet sent
// while a client is attached, so it marks when the last viewer was served.
func (obj *StorageST) ClientIdle(streamID string, channelID string, d time.Duration) bool {
	obj.mutex.Lock()
	defer obj.mutex.Unlock()
	streamTmp, ok := obj.Streams[streamID]
	if !ok {
		return true
	}
	channelTmp, ok := streamTmp.Channels[channelID]
	if !ok {
		return true
	}
	return len(channelTmp.clients) == 0 && time.Since(channelTmp.ack) >= d
}

// StreamChannelTouch records activity on a channel now. The stream calls it
// when the camera connects and when codecs arrive, so the on-demand idle
// timeout counts from then: a viewer whose WebRTC answer needs those codecs is
// registered only after they are available.
func (obj *StorageST) StreamChannelTouch(streamID string, channelID string) {
	obj.mutex.Lock()
	defer obj.mutex.Unlock()
	if streamTmp, ok := obj.Streams[streamID]; ok {
		if channelTmp, ok := streamTmp.Channels[channelID]; ok {
			channelTmp.ack = time.Now()
			streamTmp.Channels[channelID] = channelTmp
			obj.Streams[streamID] = streamTmp
		}
	}
}

//ClientHas check is client ext
func (obj *StorageST) ClientHas(streamID string, channelID string) bool {
	obj.mutex.Lock()
	defer obj.mutex.Unlock()
	streamTmp, ok := obj.Streams[streamID]
	if !ok {
		return false
	}
	channelTmp, ok := streamTmp.Channels[channelID]
	if !ok {
		return false
	}
	if time.Now().Sub(channelTmp.ack).Seconds() > 30 {
		return false
	}
	return true
}
