package handler

import (
	"strconv"
	"strings"
	"time"

	"github.com/codecrafters-io/redis-starter-go/internal/resp"
)

func HandleSet(ctx *CommandContext) {
	if len(ctx.Args) < 2 {
		resp.WriteSimpleError(
			ctx.Writer,
			InvalidArgumentErrorMessage(ctx.Name),
			resp.DefaultError,
		)
		return
	}
	key := ctx.Args[0]
	value := ctx.Args[1]
	var expiry time.Time
	if len(ctx.Args) > 2 {
		if strings.ToUpper(ctx.Args[2]) != "PX" || len(ctx.Args) != 4 {
			resp.WriteSimpleError(ctx.Writer, "Syntax error", resp.DefaultError)
			return
		}
		milliSeconds, err := strconv.Atoi(ctx.Args[3])
		if err != nil {
			resp.WriteSimpleError(
				ctx.Writer,
				"Value is not an integer or out of range",
				resp.DefaultError,
			)
			return
		}
		expiry = time.Now().Add(time.Duration(milliSeconds) * time.Millisecond)
	}
	ctx.Store.Set(key, value, expiry)
	if ctx.Config.IsMaster() {
		resp.WriteSimpleString(ctx.Writer, "OK")
	}
}
