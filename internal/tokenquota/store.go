package tokenquota

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/redis/go-redis/v9"
)

var (
	ErrUnavailable = errors.New("quota unavailable")
	ErrNotFound    = errors.New("quota rule not found")
	ErrRevision    = errors.New("quota revision mismatch")
)

type Store struct {
	client *redis.Client
	prefix string
}

func NewStore(client *redis.Client, prefix string) *Store {
	return &Store{client: client, prefix: prefix + "tq:v1:{tq}:"}
}

func (s *Store) ready(ctx context.Context, c redis.Cmdable) error {
	state, err := c.Get(ctx, s.prefix+"state").Result()
	if err != nil || state != "ready" {
		return ErrUnavailable
	}
	return nil
}

func (s *Store) ref(id string) string { return s.prefix + "rule:" + id + ":" }

func readVersion(ctx context.Context, c redis.Cmdable, ref, revision string) (q.Version, error) {
	var v q.Version
	body, err := c.Get(ctx, ref+"rev:"+revision).Bytes()
	if err == nil {
		err = json.Unmarshal(body, &v)
	}
	if err != nil || v.Revision <= 0 || len(v.Periods) == 0 {
		return v, ErrUnavailable
	}
	return v, nil
}

func head(ctx context.Context, c redis.Cmdable, ref string) (string, error) {
	revision, err := c.Get(ctx, ref+"head").Result()
	if err == redis.Nil {
		return "", nil
	}
	return revision, err
}

func active(ctx context.Context, c redis.Cmdable, ref string, ms int64) (q.Version, error) {
	versions, err := c.ZRevRangeByScore(ctx, ref+"timeline", &redis.ZRangeBy{Min: "-inf", Max: strconv.FormatInt(ms, 10), Count: 1}).Result()
	if err != nil || len(versions) == 0 {
		return q.Version{}, err
	}
	return readVersion(ctx, c, ref, strings.TrimLeft(versions[0], "0"))
}

func (s *Store) Get(ctx context.Context, id string) (q.Rule, error) {
	if err := s.ready(ctx, s.client); err != nil {
		return q.Rule{}, err
	}
	ref := s.ref(id)
	rev, err := head(ctx, s.client, ref)
	if err != nil {
		return q.Rule{}, err
	}
	if rev == "" {
		return q.Rule{}, ErrNotFound
	}
	v, err := readVersion(ctx, s.client, ref, rev)
	return v.Rule, err
}

func (s *Store) Now(ctx context.Context) (int64, error) {
	t, err := s.client.Time(ctx).Result()
	return t.UnixMilli(), err
}

func (s *Store) Write(ctx context.Context, target q.Rule, expected int64) (result q.Rule, err error) {
	id := q.Digest(target.Service, target.APIKeyHash)
	ref := s.ref(id)
	for attempt := 0; attempt < 4; attempt++ {
		err = s.client.Watch(ctx, func(tx *redis.Tx) error {
			if err := s.ready(ctx, tx); err != nil {
				return err
			}
			rev, err := head(ctx, tx, ref)
			if err != nil {
				return err
			}
			var current q.Version
			if rev != "" {
				current, err = readVersion(ctx, tx, ref, rev)
				if err != nil {
					return err
				}
			}
			if current.Revision != expected {
				return ErrRevision
			}
			next := target
			if !next.Enabled {
				next.Periods = current.Periods
			}
			if current.Revision != 0 && current.Enabled == next.Enabled && slices.Equal(current.Periods, next.Periods) {
				result = current.Rule
				return nil
			}
			if current.Revision == math.MaxInt64 {
				return ErrUnavailable
			}
			indexType, err := tx.Type(ctx, s.prefix+"index").Result()
			if err != nil || (indexType != "none" && indexType != "zset") {
				return ErrUnavailable
			}
			now, err := tx.Time(ctx).Result()
			if err != nil {
				return err
			}
			ms := now.UnixMilli()
			effective, schedule := ms, ms
			live, err := active(ctx, tx, ref, ms)
			if err != nil {
				return err
			}
			if next.Enabled && live.Enabled {
				if q.SameSchedule(live.Periods, next.Periods) {
					schedule = live.ScheduleStartMS
				} else if w, ok := q.FindWindow(live, ms); ok {
					effective, schedule = w.EndMS, w.EndMS
				}
			}
			next.Revision = current.Revision + 1
			next.EffectiveMS = effective
			body, err := json.Marshal(q.Version{Rule: next, ScheduleStartMS: schedule})
			if err != nil {
				return err
			}
			newRev := strconv.FormatInt(next.Revision, 10)
			_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.ZRemRangeByScore(ctx, ref+"timeline", "("+strconv.FormatInt(ms, 10), "+inf")
				p.Set(ctx, ref+"rev:"+newRev, body, 0)
				p.ZAdd(ctx, ref+"timeline", redis.Z{Score: float64(effective), Member: fmt.Sprintf("%019d", next.Revision)})
				p.Set(ctx, ref+"head", newRev, 0)
				p.ZAdd(ctx, s.prefix+"index", redis.Z{Member: id})
				return nil
			})
			result = next
			return err
		}, ref+"head", ref+"timeline", s.prefix+"index", s.prefix+"state")
		if err != redis.TxFailedErr {
			return result, err
		}
	}
	return q.Rule{}, ErrUnavailable
}

func (s *Store) List(ctx context.Context, after string, limit int64) ([]q.Rule, *string, error) {
	if err := s.ready(ctx, s.client); err != nil {
		return nil, nil, err
	}
	start := "-"
	if after != "" {
		start = "(" + after
	}
	ids, err := s.client.ZRangeByLex(ctx, s.prefix+"index", &redis.ZRangeBy{Min: start, Max: "+", Count: limit + 1}).Result()
	if err != nil {
		return nil, nil, err
	}
	var cursor *string
	if int64(len(ids)) > limit {
		next := ids[limit-1]
		cursor = &next
		ids = ids[:limit]
	}
	items := make([]q.Rule, 0, len(ids))
	for _, id := range ids {
		r, err := s.Get(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		items = append(items, r)
	}
	return items, cursor, nil
}

type Usage struct {
	Matched bool `json:"matched"`
	q.Window
	Used      int64 `json:"used_tokens"`
	Remaining int64 `json:"remaining_tokens"`
}

func (s *Store) Usage(ctx context.Context, service, keyHash, user string, ms int64, requireRule bool) (Usage, error) {
	ref := s.ref(q.Digest(service, keyHash))
	for attempt := 0; attempt < 3; attempt++ {
		if err := s.ready(ctx, s.client); err != nil {
			return Usage{}, err
		}
		rev, err := head(ctx, s.client, ref)
		if err != nil {
			return Usage{}, err
		}
		if rev == "" && requireRule {
			return Usage{}, ErrNotFound
		}
		v, err := active(ctx, s.client, ref, ms)
		if err != nil {
			return Usage{}, err
		}
		w, matched := q.FindWindow(v, ms)
		keys := []string{s.prefix + "state", ref + "head"}
		if matched && user != "" && (w.Limit != 0 || requireRule) {
			keys = append(keys, s.prefix+"used:"+q.Account(service, keyHash, user, w.StartMS))
		}
		values, err := readUsage.Run(ctx, s.client, keys).Slice()
		if err != nil || values[0] != "ready" {
			return Usage{}, ErrUnavailable
		}
		current, _ := values[1].(string)
		if current != rev {
			continue
		}
		var used int64
		if len(keys) == 3 && values[2] != nil {
			value, ok := values[2].(string)
			if !ok {
				return Usage{}, ErrUnavailable
			}
			used, err = strconv.ParseInt(value, 10, 64)
			if err != nil || used < 0 || strconv.FormatInt(used, 10) != value {
				return Usage{}, ErrUnavailable
			}
		}
		return Usage{Matched: matched, Window: w, Used: used, Remaining: max(0, w.Limit-used)}, nil
	}
	return Usage{}, ErrUnavailable
}

func (s *Store) Resolve(ctx context.Context, charge q.Charge, started int64) (q.Charge, bool, error) {
	if err := s.ready(ctx, s.client); err != nil {
		return charge, false, err
	}
	v, err := active(ctx, s.client, s.ref(q.Digest(charge.Service, charge.APIKeyHash)), started)
	if err != nil {
		return charge, false, err
	}
	window, matched := q.FindWindow(v, started)
	if !matched {
		return charge, false, nil
	}
	return charge.Resolve(window, started), true, nil
}

var debit = redis.NewScript(`
local function valid(s)
    return #s <= 19 and (#s < 19 or s <= "9223372036854775807")
       and (s == "0" or string.match(s, "^[1-9][0-9]*$"))
end
if redis.call("GET", KEYS[1]) ~= "ready" then return "unavailable" end
local seen = redis.call("GET", KEYS[3])
if seen then
    if seen == ARGV[1] then return "already_applied" end
    return "conflict"
end
local used = redis.call("GET", KEYS[2]) or "0"
local add = ARGV[2]
if not valid(used) or not valid(add) then return "invalid_or_overflow" end
local i,j,carry = #used,#add,0
local total = ""
while i > 0 or j > 0 or carry > 0 do
    local sum = (i > 0 and string.byte(used,i)-48 or 0)
              + (j > 0 and string.byte(add,j)-48 or 0) + carry
    total = string.char(48+sum%10)..total
    i,j,carry = i-1,j-1,math.floor(sum/10)
end
if not valid(total) then return "invalid_or_overflow" end
redis.call("MSET",KEYS[2],total,KEYS[3],ARGV[1])
return "applied"
`)

func (s *Store) Debit(ctx context.Context, id string, c q.Charge) (string, error) {
	if c.Resolution != "resolved" || c.Input < 0 || c.Output < 0 || c.Input > math.MaxInt64-c.Output {
		return "", ErrUnavailable
	}
	return debit.Run(ctx, s.client, []string{s.prefix + "state",
		s.prefix + "used:" + q.Account(c.Service, c.APIKeyHash, c.UserID, c.StartMS), s.prefix + "seen:" + id},
		c.ChargeDigest, strconv.FormatInt(c.Input+c.Output, 10)).Text()
}

type Resolution struct {
	Charge  q.Charge
	Matched bool
	Err     error
}

type Submission struct {
	ResolveOnly chan<- Resolution
	ID          string
	StartedMS   int64
	Charge      q.Charge
}

func (s *Store) Settle(ctx context.Context, submission Submission) (string, error) {
	c := submission.Charge
	if c.Resolution == "pending_rule" {
		resolved, matched, err := s.Resolve(ctx, c, submission.StartedMS)
		if err != nil {
			return "", err
		}
		if !matched {
			return "no_rule", nil
		}
		c = resolved
	}
	return s.Debit(ctx, submission.ID, c)
}

// Explicit GETs preserve wrong-type errors instead of treating them as absent keys.
var readUsage = redis.NewScript(`
return {redis.call("GET",KEYS[1]),redis.call("GET",KEYS[2]),
        #KEYS == 3 and redis.call("GET",KEYS[3]) or false}
`)
