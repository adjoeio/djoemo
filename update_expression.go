package djoemo

type UpdateExpression string

const (
	Set            UpdateExpression = "Set"
	SetSet         UpdateExpression = "SetSet"
	SetIfNotExists UpdateExpression = "SetIfNotExists"
	SetExpr        UpdateExpression = "SetExpr"
	Add            UpdateExpression = "ADD"
)

type UpdateExpressions map[UpdateExpression]map[string]any
