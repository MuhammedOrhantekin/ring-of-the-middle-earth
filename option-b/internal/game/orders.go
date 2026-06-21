package game

// OrderType enumerates every valid order type (Section 5.3).
type OrderType string

const (
	OrderAssignRoute     OrderType = "ASSIGN_ROUTE"
	OrderRedirectUnit    OrderType = "REDIRECT_UNIT"
	OrderDestroyRing     OrderType = "DESTROY_RING"
	OrderMaiaAbility     OrderType = "MAIA_ABILITY"
	OrderBlockPath       OrderType = "BLOCK_PATH"
	OrderSearchPath      OrderType = "SEARCH_PATH"
	OrderAttackRegion    OrderType = "ATTACK_REGION"
	OrderReinforceRegion OrderType = "REINFORCE_REGION"
	OrderFortifyRegion   OrderType = "FORTIFY_REGION"
	OrderDeployNazgul    OrderType = "DEPLOY_NAZGUL"
)

// ErrorCode enumerates every validation error (Section 5.4).
type ErrorCode string

const (
	ErrWrongTurn              ErrorCode = "WRONG_TURN"
	ErrNotYourUnit            ErrorCode = "NOT_YOUR_UNIT"
	ErrInvalidPath            ErrorCode = "INVALID_PATH"
	ErrPathBlocked            ErrorCode = "PATH_BLOCKED"
	ErrUnitNotAdjacent        ErrorCode = "UNIT_NOT_ADJACENT"
	ErrInvalidTarget          ErrorCode = "INVALID_TARGET"
	ErrDuplicateUnitOrder     ErrorCode = "DUPLICATE_UNIT_ORDER"
	ErrAbilityOnCooldown      ErrorCode = "ABILITY_ON_COOLDOWN"
	ErrMaiaDisabled           ErrorCode = "MAIA_DISABLED"
	ErrDestroyConditionNotMet ErrorCode = "DESTROY_CONDITION_NOT_MET"
)

// Order is the raw structure submitted by a player (Section 5.3).
type Order struct {
	OrderType OrderType `json:"orderType"`
	PlayerID  string    `json:"playerId"`
	UnitID    string    `json:"unitId"`
	Turn      int       `json:"turn"`

	// Only one of these parameter groups is usually populated. The JSON shape
	// mirrors the inner payload used by Kafka Streams validation.

	// AssignRoute / RedirectUnit
	PathIDs    []string `json:"pathIds,omitempty"`
	NewPathIDs []string `json:"newPathIds,omitempty"`

	// BlockPath / SearchPath / MaiaAbility
	PathID       string `json:"pathId,omitempty"`
	TargetPathID string `json:"targetPathId,omitempty"`

	// AttackRegion / ReinforceRegion / DeployNazgul
	TargetRegion string `json:"targetRegion,omitempty"`
}

// ValidationError wraps an order that failed validation.
type ValidationError struct {
	Order     Order
	ErrorCode ErrorCode
	Message   string
}

func (e *ValidationError) Error() string {
	return string(e.ErrorCode) + ": " + e.Message
}
