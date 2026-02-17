package handler

import "github.com/codecrafters-io/redis-starter-go/internal/resp"

func HandleEcho(ctx *CommandContext) {
	if len(ctx.Args) != 1 {
		resp.WriteSimpleError(
			ctx.Writer,
			InvalidArgumentErrorMessage(ctx.Name),
			resp.DefaultError,
		)
		return
	}
	resp.WriteBulkString(ctx.Writer, ctx.Args[0])
}
