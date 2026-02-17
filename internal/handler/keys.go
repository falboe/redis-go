package handler

import "github.com/codecrafters-io/redis-starter-go/internal/resp"

func HandleKeys(ctx *CommandContext) {
	if len(ctx.Args) != 1 {
		resp.WriteSimpleError(
			ctx.Writer,
			"wrong number of arguments for 'keys' command",
			resp.DefaultError,
		)
		return
	}

	pattern := ctx.Args[0]
	keys, err := ctx.Store.Keys(pattern)
	if err != nil {
		resp.WriteSimpleError(ctx.Writer, err.Error(), resp.DefaultError)
		return
	}
	resp.WriteArray(ctx.Writer, keys)
}
