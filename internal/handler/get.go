package handler

import "github.com/codecrafters-io/redis-starter-go/internal/resp"

func HandleGet(ctx *CommandContext) {
	if len(ctx.Args) != 1 {
		resp.WriteSimpleError(
			ctx.Writer,
			InvalidArgumentErrorMessage(ctx.Name),
			resp.DefaultError,
		)
		return
	}
	key := ctx.Args[0]
	value, ok := ctx.Store.Get(key)
	if !ok {
		resp.WriteBulkString(ctx.Writer, "")
		return
	}
	resp.WriteBulkString(ctx.Writer, value)
}
