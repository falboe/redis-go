package handler

import (
	"fmt"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

func HandleInfo(ctx *CommandContext) {
	if len(ctx.Args) != 1 {
		resp.WriteSimpleError(
			ctx.Writer,
			InvalidArgumentErrorMessage(ctx.Name),
			resp.DefaultError,
		)
		return
	}
	section := strings.ToLower(ctx.Args[0])

	if section == "replication" {
		var infoBuilder strings.Builder

		infoBuilder.WriteString(fmt.Sprintf("role:%s\n", ctx.Config.Role))
		infoBuilder.WriteString(
			fmt.Sprintf("master_replid:%s\n", ctx.Config.MasterReplID),
		)
		infoBuilder.WriteString(
			fmt.Sprintf("master_repl_offset:%d\n", ctx.Config.MasterReplOffset),
		)
		res := infoBuilder.String()
		resp.WriteBulkString(ctx.Writer, res)
	} else {
		resp.WriteBulkString(ctx.Writer, "")
	}
}
