package handler

import (
	"strconv"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

func HandleReplconf(ctx *CommandContext) {
	if len(ctx.Args) < 1 {
		resp.WriteSimpleError(
			ctx.Writer,
			"wrong number of arguments for 'replconf' command",
			resp.DefaultError,
		)
		return
	}

	subCommand := strings.ToUpper(ctx.Args[0])
	switch subCommand {
	case "LISTENING-PORT", "CAPA":
		resp.WriteSimpleString(ctx.Writer, "OK")
	case "ACK":
		if len(ctx.Args) != 2 {
			return
		}
		offset, err := strconv.ParseInt(ctx.Args[1], 10, 64)
		if err != nil {
			return
		}
		ctx.Propagator.UpdateReplicaAck(ctx.Writer, offset)
	default:
		resp.WriteSimpleError(
			ctx.Writer,
			"unrecognized 'replconf' subcommand",
			resp.DefaultError,
		)
	}
}
