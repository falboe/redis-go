package handler

import (
	"net"

	"github.com/codecrafters-io/redis-starter-go/internal/config"
	"github.com/codecrafters-io/redis-starter-go/internal/replication"
	"github.com/codecrafters-io/redis-starter-go/internal/store"
)

type CommandContext struct {
	Writer     net.Conn
	Name       string
	Args       []string
	Store      *store.Store
	Config     *config.Config
	Propagator *replication.Propagator
}

type CommandFunc func(ctx *CommandContext)
