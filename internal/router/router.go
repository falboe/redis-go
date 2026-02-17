package router

import (
	"fmt"
	"net"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/internal/config"
	"github.com/codecrafters-io/redis-starter-go/internal/handler"
	"github.com/codecrafters-io/redis-starter-go/internal/replication"
	"github.com/codecrafters-io/redis-starter-go/internal/resp"
	"github.com/codecrafters-io/redis-starter-go/internal/store"
)

type ICommandHandler any

type Router struct {
	store      *store.Store
	config     *config.Config
	propagator *replication.Propagator
	commands   map[string]ICommandHandler
}

func NewRouter(
	s *store.Store,
	c *config.Config,
	p *replication.Propagator,
) *Router {
	r := &Router{
		store:      s,
		config:     c,
		propagator: p,
		commands:   make(map[string]ICommandHandler),
	}
	r.Register("PING", handler.CommandFunc(handler.HandlePing))
	r.Register("ECHO", handler.CommandFunc(handler.HandleEcho))
	r.Register("SET", withPropagation(handler.HandleSet, p))
	r.Register("GET", handler.CommandFunc(handler.HandleGet))
	r.Register("KEYS", handler.CommandFunc(handler.HandleKeys))
	r.Register("SAVE", handler.CommandFunc(handler.HandleSave))
	r.Register("INFO", handler.CommandFunc(handler.HandleInfo))
	r.Register("REPLCONF", handler.CommandFunc(handler.HandleReplconf))
	r.Register("PSYNC", handler.CommandFunc(handler.HandlePsync))
	r.Register("WAIT", handler.CommandFunc(handler.HandleWait))

	configRouter := &Router{
		store:    s,
		config:   c,
		commands: make(map[string]ICommandHandler),
	}
	configRouter.Register("GET", handler.CommandFunc(handler.HandleConfigGet))

	r.Register("CONFIG", configRouter)

	return r
}

func (r *Router) Register(name string, fn ICommandHandler) {
	r.commands[strings.ToUpper(name)] = fn
}

func (r *Router) Route(conn net.Conn, cmdParts []string) {
	if len(cmdParts) == 0 {
		resp.WriteSimpleError(conn, "no command specified", resp.DefaultError)
		return
	}
	commandName := strings.ToUpper(cmdParts[0])
	args := cmdParts[1:]

	handlerType, ok := r.commands[commandName]
	if !ok {
		message := fmt.Sprintf("unknown command '%s'", commandName)
		resp.WriteSimpleError(conn, message, resp.DefaultError)
		return
	}
	switch h := handlerType.(type) {
	case handler.CommandFunc:
		ctx := &handler.CommandContext{
			Writer:     conn,
			Name:       commandName,
			Args:       args,
			Store:      r.store,
			Config:     r.config,
			Propagator: r.propagator,
		}
		h(ctx)
	case *Router:
		h.Route(conn, args)
	default:
		resp.WriteSimpleError(conn, "invalid command handler type", resp.DefaultError)
	}
}

func withPropagation(
	fn handler.CommandFunc,
	p *replication.Propagator,
) handler.CommandFunc {
	return func(ctx *handler.CommandContext) {
		fn(ctx)
		if ctx.Config.IsMaster() {
			cmdParts := append([]string{ctx.Name}, ctx.Args...)
			p.Propagate(cmdParts)
		}
	}
}
