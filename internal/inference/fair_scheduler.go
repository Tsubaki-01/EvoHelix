package inference

import "github.com/Tsubaki-01/EvoHelix/internal/protocol"

const (
	onlineLane = 0
	evalLane   = 1
)

var laneNames = [2]string{protocol.LaneOnline, protocol.LaneEval}

// SlotConfig configures guaranteed-quota weighted fair scheduling for one model pool.
type SlotConfig struct {
	TotalSlots     int // Total concurrent upstream calls per model (default 100).
	OnlineMaxSlots int // Upper cap for online lane; remainder is guaranteed to eval (default 90).
	OnlineWeight   int // Weighted turns granted to online per cycle (default 9).
	EvalWeight     int // Weighted turns granted to eval per cycle (default 1).
}

func DefaultSlotConfig() SlotConfig {
	return SlotConfig{
		TotalSlots:     100,
		OnlineMaxSlots: 90,
		OnlineWeight:   9,
		EvalWeight:     1,
	}
}

func (c SlotConfig) normalized() SlotConfig {
	def := DefaultSlotConfig()
	if c.TotalSlots <= 0 {
		c.TotalSlots = def.TotalSlots
	}
	if c.OnlineMaxSlots <= 0 || c.OnlineMaxSlots > c.TotalSlots {
		c.OnlineMaxSlots = min(def.OnlineMaxSlots, c.TotalSlots)
	}
	if c.OnlineWeight <= 0 {
		c.OnlineWeight = def.OnlineWeight
	}
	if c.EvalWeight <= 0 {
		c.EvalWeight = def.EvalWeight
	}
	return c
}

// FairSlotScheduler implements 9:1 weighted fair scheduling with guaranteed eval
// floor slots (10%) and elastic 100% slot borrowing when the online lane is idle.
type FairSlotScheduler struct {
	cfg  SlotConfig
	turn int
}

func NewFairSlotScheduler(cfg SlotConfig) *FairSlotScheduler {
	return &FairSlotScheduler{cfg: cfg.normalized()}
}

func (s *FairSlotScheduler) TotalSlots() int { return s.cfg.TotalSlots }

// Choose selects the next lane to admit (onlineLane, evalLane, or -1 if saturated/idle).
func (s *FairSlotScheduler) Choose(onlineReady, evalReady bool, onlineInFlight, evalInFlight int) int {
	total := onlineInFlight + evalInFlight
	if total >= s.cfg.TotalSlots {
		return -1
	}

	evalReserved := s.cfg.TotalSlots - s.cfg.OnlineMaxSlots
	isEvalTurn := s.turn >= s.cfg.OnlineWeight

	// Grant eval immediately when online is idle, or when eval holds fewer than its
	// reserved floor and either its weighted turn arrived or online reached its cap.
	if evalReady && (!onlineReady || (evalInFlight < evalReserved && (isEvalTurn || onlineInFlight >= s.cfg.OnlineMaxSlots))) {
		return evalLane
	}
	if onlineReady && onlineInFlight < s.cfg.OnlineMaxSlots {
		return onlineLane
	}
	if evalReady {
		return evalLane
	}
	return -1
}

// RecordGrant advances the weighted round-robin pointer when both lanes contend.
func (s *FairSlotScheduler) RecordGrant(lane int, bothReady bool) {
	if !bothReady {
		return
	}
	cycle := s.cfg.OnlineWeight + s.cfg.EvalWeight
	isEvalTurn := s.turn >= s.cfg.OnlineWeight
	if (isEvalTurn && lane == evalLane) || (!isEvalTurn && lane == onlineLane) {
		s.turn = (s.turn + 1) % cycle
	}
}
