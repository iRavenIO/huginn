package meter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/nats-io/nats.go/jetstream"
)

// This part (a consumer in batches, and the read of what waits) belongs in odin/pkg/queue.

const (
	batchRows  = 1000
	batchWait  = time.Second
	retryAfter = 5 * time.Second
	// maxBacklog is how many waiting records are read at once. With more, the rebuild waits.
	maxBacklog = 100_000
	atForm     = "2006-01-02 15:04:05.000"
)

// row is one record of usage as the gateway publishes it.
type row struct {
	Call, At, Tenant, User                                  string
	Groups                                                  []string
	Key, Client, Caller, Name, Model, Provider, Route, Door string
	Rule, Policy                                            string
	Tries, Cached, Estimated                                uint8
	Status                                                  string
	ErrorCode                                               string `json:"error_code"`
	DurationMs                                              uint32 `json:"duration_ms"`
	FirstByteMs                                             uint32 `json:"first_byte_ms"`
	InputToken                                              uint64 `json:"input_token"`
	CachedInputToken                                        uint64 `json:"cached_input_token"`
	CacheWriteToken                                         uint64 `json:"cache_write_token"`
	OutputToken                                             uint64 `json:"output_token"`
	ReasoningToken                                          uint64 `json:"reasoning_token"`
	Image                                                   uint32
	AudioSecond                                             float32 `json:"audio_second"`
	VideoSecond                                             float32 `json:"video_second"`
	Character                                               uint64
	Request                                                 uint32
	Credits                                                 uint64
	GuardCredits                                            uint64 `json:"guard_credits"`
	SavedCredits                                            uint64 `json:"saved_credits"`
	Tags                                                    map[string]string
	Job                                                     string
	StandsFor                                               uint32 `json:"stands_for"`
	RefusedBy                                               string `json:"refused_by"`
	Retry                                                   string `json:"retry"`
	Run                                                     string
	RunCeiling                                              uint64 `json:"run_ceiling"`
	at                                                      time.Time
}

const columns = "call, at, tenant, user, groups, key, client, caller, name, model, provider, route, door, rule, " +
	"policy, tries, cached, estimated, status, error_code, duration_ms, first_byte_ms, input_token, " +
	"cached_input_token, cache_write_token, output_token, reasoning_token, image, audio_second, video_second, " +
	"character, request, credits, guard_credits, saved_credits, tags, job, stands_for, refused_by, run, run_ceiling, retry"

func (r *row) values() []any {
	return []any{r.Call, r.at, r.Tenant, r.User, r.Groups, r.Key, r.Client, r.Caller, r.Name, r.Model, r.Provider,
		r.Route, r.Door, r.Rule, r.Policy, r.Tries, r.Cached, r.Estimated, r.Status, r.ErrorCode, r.DurationMs,
		r.FirstByteMs, r.InputToken, r.CachedInputToken, r.CacheWriteToken, r.OutputToken, r.ReasoningToken, r.Image,
		r.AudioSecond, r.VideoSecond, r.Character, r.Request, r.Credits, r.GuardCredits, r.SavedCredits, r.Tags, r.Job, r.StandsFor, r.RefusedBy,
		r.Run, r.RunCeiling, r.Retry}
}

// parse reads one message. An error means that it can never be written.
func (s *Service) parse(data []byte) (*row, error) {
	var m queue.Message
	if err := json.Unmarshal(data, &m); err != nil || m.V != queue.Form || m.Tenant != s.Tenant {
		return nil, errors.New("meter: not a message of this installation")
	}
	return s.parseRow(m.Data)
}

func (s *Service) parseRow(data []byte) (*row, error) {
	r := &row{}
	if err := json.Unmarshal(data, r); err != nil {
		return nil, errors.New("meter: not a record of usage")
	}
	at, err := time.ParseInLocation(atForm, r.At, time.UTC)
	const most = uint64(meterkeys.MaxAmount)
	if err != nil || r.Call == "" || len(r.Call) > 128 || r.Tenant != s.Tenant || at.Year() < 2000 || at.Year() > 2200 ||
		r.Credits > most || r.GuardCredits > most || r.SavedCredits > most || r.RunCeiling > most ||
		r.Run != "" && !runForm.MatchString(r.Run) {
		return nil, errors.New("meter: a record with a value that is not allowed")
	}
	r.at = at
	if r.Groups == nil {
		r.Groups = []string{}
	}
	if r.Tags == nil {
		r.Tags = map[string]string{}
	}
	return r, nil
}

func (s *Service) consumer(ctx context.Context) (jetstream.Consumer, error) {
	return s.Stream.CreateOrUpdateConsumer(ctx, s.streamName(), jetstream.ConsumerConfig{Durable: s.consumerName(),
		FilterSubject: s.subject(), AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute, MaxDeliver: -1,
		MaxAckPending: 4 * batchRows})
}

// Record writes the usage until ctx ends. While there is no trace store the messages stay in the queue.
func (s *Service) Record(ctx context.Context) {
	failing := false
	for ctx.Err() == nil {
		err := s.RecordBatch(ctx)
		if err == nil {
			failing = false
			continue
		}
		if !failing && ctx.Err() == nil {
			logx.Event(ctx, "meter.usage_not_written")
		}
		failing = true
		select {
		case <-ctx.Done():
		case <-time.After(retryAfter):
		}
	}
}

// RecordBatch takes what waits, for at most one second or 1,000 records, writes it and only then
// acknowledges it. A record that arrives twice has the same call and time, so the table keeps one, also when
// the two came in different batches or after a restart: reads use FINAL. When the write fails nothing is
// acknowledged and all come again. A message that can never be written is taken out alone, with an alert that
// names its place in the stream, where it stays for as long as the stream keeps it.
func (s *Service) RecordBatch(ctx context.Context) error {
	db, err := s.Trace(ctx)
	if err != nil {
		return err
	}
	cons, err := s.consumer(ctx)
	if err != nil {
		return err
	}
	batch, err := cons.Fetch(batchRows, jetstream.FetchMaxWait(batchWait))
	if err != nil {
		return err
	}
	var taken []jetstream.Msg
	var rows [][]any
	var runs, full []string
	for m := range batch.Messages() {
		r, err := s.parse(m.Data())
		if err != nil {
			s.refuse(ctx, m)
			continue
		}
		taken, rows = append(taken, m), append(rows, r.values())
		if r.Run != "" {
			runs = append(runs, r.Run)
			if r.RefusedBy == meterkeys.KindRun+":"+r.Run+":"+meterkeys.KindRun && !slices.Contains(full, r.Run) {
				full = append(full, r.Run)
			}
		}
	}
	if err := s.insert(ctx, db, rows); err != nil {
		for _, m := range taken {
			_ = m.NakWithDelay(retryAfter)
		}
		return err
	}
	for _, m := range taken {
		if err := m.Ack(); err != nil {
			return err
		}
	}
	// The usage is written. That a run lives is written with its next call, if not with this one.
	if s.Frames != nil {
		if err := s.Frames.called(ctx, runs, s.Clock.Now()); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "meter.run_call_not_written", logx.ErrorKind("database"))
		}
		if err := s.tellReached(ctx, full); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "meter.run_not_told", logx.ErrorKind("database"))
		}
	}
	return batch.Error()
}

func (s *Service) insert(ctx context.Context, db *ch.Conn, rows [][]any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	table, err := s.checkedTable()
	if err != nil {
		return err
	}
	// By name: a newer copy may have added a column that this one does not know.
	return db.InsertInto(ctx, table, strings.Split(columns, ", "), rows)
}

func (s *Service) refuse(ctx context.Context, m jetstream.Msg) {
	var sequence uint64
	if meta, err := m.Metadata(); err == nil {
		sequence = meta.Sequence.Stream
	}
	s.Dropped.Add(1)
	logx.Event(ctx, "meter.usage_refused", logx.Count(int(sequence)))
	s.alert(ctx, "raised", "huginn.consumer.stuck", map[string]any{"stream": s.streamName(), "sequence": sequence})
	_ = m.Term()
}

// waiting walks the records that are published and not yet acknowledged, oldest first. It reads the stream
// itself and takes nothing from the consumer.
func (s *Service) waiting(ctx context.Context, most int, each func(*jetstream.RawStreamMsg)) error {
	cons, err := s.consumer(ctx)
	if err != nil {
		return err
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return err
	}
	if info.NumPending == 0 && info.NumAckPending == 0 {
		return nil
	}
	stream, err := s.Stream.Stream(ctx, s.streamName())
	if err != nil {
		return err
	}
	next := info.AckFloor.Stream + 1
	for n := 0; ; n++ {
		m, err := stream.GetMsg(ctx, next, jetstream.WithGetMsgSubject(s.subject()))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if n >= most {
			if most > 1 {
				return errNotYet
			}
			return nil
		}
		each(m)
		next = m.Sequence + 1
	}
}

// Behind is the age of the oldest record not yet written, and 0 when none waits. An error means unknown.
func (s *Service) Behind(ctx context.Context) (age time.Duration, err error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = s.waiting(ctx, 1, func(m *jetstream.RawStreamMsg) { age = max(time.Since(m.Time), time.Millisecond) })
	return age, err
}

// runForm is the id that meterkeys gives the counter of a run.
var runForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

// tableForm is a database and a table: a name without its database would be another installation's by chance.
var tableForm = regexp.MustCompile(`^[a-z0-9_]+\.[a-z0-9_]+$`)

// checkedTable returns the table's name after checking it, for the texts of statements.
func (s *Service) checkedTable() (string, error) {
	t := s.Database + ".usage"
	if !tableForm.MatchString(t) {
		return "", fmt.Errorf("meter: not the name of a table")
	}
	return t, nil
}
