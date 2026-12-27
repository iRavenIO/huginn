package meter

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/odin/pkg/logx"
)

func (s *Service) teller() *alerts.Teller {
	s.telling.Do(func() { s.ceilingAlerts = &alerts.Teller{Marks: s.Meter, Queue: s.Queue} })
	return s.ceilingAlerts
}

// ClearCeilings clears the ceiling alerts of the subjects of which no window is over its mark any more: a new
// window began, or the ceiling was raised or removed. What is crossed after a clear is raised again. Every copy runs it; one takes each mark and tells it.
func (s *Service) ClearCeilings(ctx context.Context) error {
	teller := s.teller()
	defer teller.Say()
	marks, err := s.Meter.Marks(ctx)
	if err != nil {
		return err
	}
	rows, err := s.Catalog.Store.Load(ctx)
	if err != nil {
		return err
	}
	zone, err := s.Zone()
	if err != nil {
		return err
	}
	var on []domain.Ceiling
	for _, c := range rows.Ceilings {
		if c.Enabled {
			on = append(on, c)
		}
	}
	cat := meterkeys.FromRows(zone, on, rows.Providers)
	if err := s.afterRaises(ctx, teller, cat, on, zone); err != nil {
		return err
	}
	for _, m := range marks {
		level := meterkeys.LevelWarn
		if m.Kind == alerts.CeilingReached {
			level = meterkeys.LevelReached
		}
		kind, id, _ := strings.Cut(m.ID, ":")
		cells, err := meterkeys.SubjectCells(cat, kind, id, s.Clock.Now())
		if err != nil {
			logx.Event(ctx, "meter.ceiling_alert_unknown", logx.ErrorKind("mark"))
			continue
		}
		windows, err := meterkeys.SubjectWindows(kind, id, zone, s.Clock.Now())
		if err != nil {
			return err
		}
		cleared, err := s.Meter.ClearUnder(ctx, m.Kind, m.ID, level, cells, windows)
		if err != nil {
			return err
		}
		if cleared {
			teller.Cleared(m.Kind, m.ID, alerts.SubjectData(kind, id))
		}
	}
	return nil
}

// afterRaises tells the alerts that are due because a raise ended in the present window: the spending may be
// over the ordinary limit, and with every call refused, or none made, no settlement says so. The marks of the
// cells keep it to once. The subjects of a default are not known here: the first refused call tells theirs.
func (s *Service) afterRaises(ctx context.Context, teller *alerts.Teller, cat meterkeys.Catalogue,
	on []domain.Ceiling, zone *time.Location) error {
	if ready, err := s.Meter.Ready(ctx); err != nil || !ready {
		return err
	}
	now := s.Clock.Now()
	for _, c := range on {
		kind, id := c.SubjectKind, c.SubjectID
		if kind == meterkeys.KindInstallation {
			id = "-"
		}
		if c.RaisedUntil == nil || now.Before(*c.RaisedUntil) || id == "" {
			continue
		}
		window, err := domain.WindowAt(c.Window, now, zone)
		if err != nil {
			return err
		}
		if c.RaisedUntil.Before(window.Start) {
			continue
		}
		cells, err := meterkeys.SubjectCells(cat, kind, id, now)
		if err != nil {
			return err
		}
		cells = slices.DeleteFunc(cells, func(x meterkeys.Cell) bool { return x.Window != c.Window })
		due, err := s.Meter.Due(ctx, cells)
		if err != nil {
			return err
		}
		for _, w := range due {
			alert := alerts.CeilingWarn
			if w.Level == meterkeys.LevelReached {
				alert = alerts.CeilingReached
			}
			data := alerts.SubjectData(kind, id)
			data["window"], data["amount_credits"], data["limit_credits"] = w.Cell.Window, w.Settled, w.Cell.Limit
			teller.Announce(ctx, alert, alerts.Subject(kind, id), data)
		}
	}
	return nil
}
