package replication

import (
	"bytes"
	"log"
	"maps"
	"net"
	"sync"
	"time"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

type ReplicaInfo struct {
	Conn        net.Conn
	AckOffset   int64
	LastAckTime time.Time
	ackChan     chan int64
}

type Propagator struct {
	replicas          map[net.Conn]*ReplicaInfo
	propagationOffset int64
	mu                sync.RWMutex
}

func NewPropagator() *Propagator {
	return &Propagator{
		replicas: make(map[net.Conn]*ReplicaInfo),
	}
}

func (p *Propagator) AddReplica(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.replicas[conn] = &ReplicaInfo{
		Conn:    conn,
		ackChan: make(chan int64, 1),
	}
	log.Printf(
		"Replica %s registered. Total replicas: %d",
		conn.RemoteAddr(),
		len(p.replicas),
	)
}

func (p *Propagator) UpdateReplicaAck(conn net.Conn, offset int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if replica, ok := p.replicas[conn]; ok {
		replica.AckOffset = offset
		replica.LastAckTime = time.Now()
		replica.ackChan <- offset
	}
}

func (p *Propagator) IsEmpty() bool {
	return len(p.replicas) == 0
}

func (p *Propagator) Propagate(cmdParts []string) {
	if len(p.replicas) == 0 {
		return
	}
	var buff bytes.Buffer
	if err := resp.WriteArray(&buff, cmdParts); err != nil {
		log.Printf("Error building command to propagate: %v", err)
		return
	}
	res := buff.Bytes()

	p.mu.Lock()
	p.propagationOffset += int64(len(res))
	p.mu.Unlock()

	p.mu.RLock()

	replicasCopy := make(map[net.Conn]*ReplicaInfo, len(p.replicas))
	maps.Copy(replicasCopy, p.replicas)

	p.mu.RUnlock()

	for conn := range replicasCopy {
		go func(c net.Conn) {
			if _, err := c.Write(res); err != nil {
				log.Printf(
					"Error propagating command to replica %s: %v",
					c.RemoteAddr(),
					err,
				)
			}
		}(conn)
	}
}

func (p *Propagator) GetReplicasForWait(numReplicas int) (int, []chan int64) {
	p.mu.RLock()
	defer p.mu.Unlock()

	syncedCount := 0
	ackChannels := make([]chan int64, 0, len(p.replicas))

	for _, replica := range p.replicas {
		ackChannels = append(ackChannels, replica.ackChan)
		if replica.AckOffset >= p.propagationOffset {
			syncedCount++
		}
	}
	return syncedCount, ackChannels
}

func (p *Propagator) BroadcastAck() {
	p.mu.RLock()
	defer p.mu.RUnlock()

	var buff bytes.Buffer
	resp.WriteArray(&buff, []string{"REPLCONF", "GETACK", "*"})
	for _, replica := range p.replicas {
		go func(c net.Conn) {
			c.Write(buff.Bytes())
		}(replica.Conn)
	}
}
