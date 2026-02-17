package handler

import (
	"strings"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

func HandleConfigGet(ctx *CommandContext) {
	if len(ctx.Args) != 1 {
		resp.WriteSimpleError(
			ctx.Writer,
			"Wrong number of arguments for 'CONFIG GET' command",
			resp.DefaultError,
		)
		return
	}

	parameter := strings.ToLower(ctx.Args[0])
	var value string

	switch parameter {
	case "dir":
		value = ctx.Config.Dir
	case "dbfilename":
		value = ctx.Config.DbFilename
	default:
		resp.WriteBulkString(ctx.Writer, "")
		return
	}

	resp.WriteArray(ctx.Writer, []any{parameter, value})
}
