package handler

func HandleSave(ctx *CommandContext) {
	ctx.Store.Save()
}
