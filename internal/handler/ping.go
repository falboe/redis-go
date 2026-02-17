package handler

import "github.com/codecrafters-io/redis-starter-go/internal/resp"

func HandlePing(ctx *CommandContext) {
	if ctx.Config.IsMaster() {
		resp.WriteSimpleString(ctx.Writer, "PONG")
	}
}
