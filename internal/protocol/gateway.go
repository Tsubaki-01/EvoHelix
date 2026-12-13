package protocol

type RouteTag struct {
	Release string `json:"release_id"`
	Version string `json:"config_version"`
	Cohort  string `json:"cohort"`
	Stage   int    `json:"stage"`
}

type GatewaySecond struct {
	RouteTag
	Unix      int64 `json:"unix"`
	Completed int64 `json:"completed"`
	Failed    int64 `json:"failed"`
}

type GatewayReport struct {
	Instance    string          `json:"instance"`
	Incarnation string          `json:"incarnation"`
	Revision    int64           `json:"revision"`
	Rows        []GatewaySecond `json:"rows"`
}
