package gateway

import (
	"context"
	"encoding/json"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

const (
	// parkLimit is the time a stopping service has to park what the queue did not take.
	parkLimit = time.Second
	// parkedAtOnce is how many parked records one turn publishes.
	parkedAtOnce = 100
)

// parkedRecord is a record as it waits in the cache.
type parkedRecord struct {
	Actor queue.Actor     `json:"actor"`
	Row   json.RawMessage `json:"row"`
}

// park keeps in the cache the records that only the queue did not take, so that any gateway can publish them.
// What a caller wrote, the tags, stays out. It returns what could not be parked.
func (g *Gateway) park(ctx context.Context, waiting []*pending) (lost []*pending) {
	records, rows := map[string]string{}, map[string]*pending{}
	for _, p := range waiting {
		call, _ := p.row["call"].(string)
		if p.hold != nil || call == "" || g.Meter == nil {
			lost = append(lost, p) // its amount was never settled, or there is nothing to park it by
			continue
		}
		p.row["tags"] = map[string]string{}
		row, err := json.Marshal(p.row)
		if err == nil {
			var b []byte
			if b, err = json.Marshal(parkedRecord{p.actor, row}); err == nil {
				records[call], rows[call] = string(b), p
				continue
			}
		}
		lost = append(lost, p)
	}
	if len(records) == 0 {
		return lost
	}
	bounded, cancel := context.WithTimeout(ctx, parkLimit)
	defer cancel()
	kept, err := g.Meter.Park(bounded, records)
	if err != nil {
		kept = nil
	}
	for _, id := range kept {
		delete(rows, id)
	}
	if len(kept) > 0 {
		logx.Event(ctx, "gateway.records_parked", logx.Count(len(kept)))
	}
	for _, p := range rows {
		lost = append(lost, p)
	}
	return lost
}

// publishParked hands the queue what stopped gateways parked. Two copies may publish one record; the usage
// table keeps one row for each call.
func (g *Gateway) publishParked(ctx context.Context) {
	if g.Meter == nil {
		return
	}
	bounded, cancel := context.WithTimeout(ctx, cacheLimit)
	defer cancel()
	records, err := g.Meter.Parked(bounded, parkedAtOnce)
	if err != nil {
		return
	}
	var sent []string
	for id, record := range records {
		var p parkedRecord
		if json.Unmarshal([]byte(record), &p) != nil {
			continue
		}
		if g.Queue.Publish(bounded, Settled, p.Actor, p.Row) != nil {
			break
		}
		sent = append(sent, id)
	}
	if g.Meter.Unpark(bounded, sent...) == nil && len(sent) > 0 {
		logx.Event(ctx, "gateway.parked_published", logx.Count(len(sent)))
	}
}
