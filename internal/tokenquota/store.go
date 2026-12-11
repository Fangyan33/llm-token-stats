package tokenquota

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"

	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"
	"github.com/redis/go-redis/v9"
)

var (
	ErrUnavailable = errors.New("quota unavailable")
	ErrNotFound    = errors.New("quota rule not found")
)

type Store struct {
	client *redis.Client
	prefix string
}

// The new storage layout intentionally does not read the old versioned ledger.
func NewStore(client *redis.Client, prefix string) *Store {
	return &Store{client: client, prefix: prefix + "tq:v2:{tq}:"}
}

func ValidKeyHash(hash string) bool {
	return credentials.ValidAPIKeyHash(hash) && hash != credentials.HashAPIKey(nil)
}

func (s *Store) ready(ctx context.Context) error {
	state, err := s.client.Get(ctx, s.prefix+"state").Result()
	if err != nil || state != "ready" {
		return ErrUnavailable
	}
	return nil
}

func (s *Store) ruleKey(id string) string { return s.prefix + "rule:" + id }
func (s *Store) usedKey(id string) string { return s.prefix + "used:" + id }
func usageField(user string, start int64) string {
	return q.Digest(user) + ":" + strconv.FormatInt(start, 10)
}

func decodeRule(body string) (q.Rule, error) {
	var rule q.Rule
	if json.Unmarshal([]byte(body), &rule) != nil || !ValidKeyHash(rule.APIKeyHash) ||
		upstreamservice.ValidateService(rule.Service, 1) != nil || q.NormalizePeriods(rule.Periods) != nil {
		return rule, ErrUnavailable
	}
	return rule, nil
}

func (s *Store) Get(ctx context.Context, id string) (q.Rule, error) {
	if err := s.ready(ctx); err != nil {
		return q.Rule{}, err
	}
	body, err := s.client.Get(ctx, s.ruleKey(id)).Result()
	if err == redis.Nil {
		return q.Rule{}, ErrNotFound
	}
	if err != nil {
		return q.Rule{}, err
	}
	return decodeRule(body)
}

func (s *Store) Now(ctx context.Context) (int64, error) {
	t, err := s.client.Time(ctx).Result()
	return t.UnixMilli(), err
}

var writeRule = redis.NewScript(`
if redis.call('GET',KEYS[1]) ~= 'ready' then return 'unavailable' end
redis.call('SET',KEYS[2],ARGV[1])
return 'ok'
`)

func (s *Store) Write(ctx context.Context, rule q.Rule) error {
	if !ValidKeyHash(rule.APIKeyHash) || upstreamservice.ValidateService(rule.Service, 1) != nil {
		return errors.New("invalid rule identity")
	}
	if err := q.NormalizePeriods(rule.Periods); err != nil {
		return err
	}
	body, err := json.Marshal(rule)
	if err != nil {
		return err
	}
	result, err := writeRule.Run(ctx, s.client, []string{s.prefix + "state", s.ruleKey(q.Digest(rule.Service, rule.APIKeyHash))}, string(body)).Text()
	if err == nil && result != "ok" {
		return ErrUnavailable
	}
	return err
}

// Reset and delete share the same atomic boundary with settlement. Deduplication
// records survive both operations, so already charged events cannot be added back.
var clearUsage = redis.NewScript(`
if redis.call('GET',KEYS[1]) ~= 'ready' then return 'unavailable' end
if not redis.call('GET',KEYS[2]) then return 'not_found' end
if ARGV[1] == 'delete' then
 redis.call('DEL',KEYS[2],KEYS[3])
elseif ARGV[2] == '' then
 redis.call('DEL',KEYS[3])
else
 local fields = redis.call('HKEYS',KEYS[3])
 for _,field in ipairs(fields) do
  if string.sub(field,1,string.len(ARGV[2])) == ARGV[2] then redis.call('HDEL',KEYS[3],field) end
 end
end
return 'ok'
`)

func (s *Store) clear(ctx context.Context, service, hash, user, action string) error {
	id := q.Digest(service, hash)
	prefix := ""
	if user != "" {
		prefix = q.Digest(user) + ":"
	}
	result, err := clearUsage.Run(ctx, s.client, []string{s.prefix + "state", s.ruleKey(id), s.usedKey(id)}, action, prefix).Text()
	if err != nil {
		return err
	}
	switch result {
	case "ok":
		return nil
	case "not_found":
		return ErrNotFound
	default:
		return ErrUnavailable
	}
}
func (s *Store) Delete(ctx context.Context, service, hash string) error {
	return s.clear(ctx, service, hash, "", "delete")
}
func (s *Store) Reset(ctx context.Context, service, hash, user string) error {
	return s.clear(ctx, service, hash, user, "reset")
}

func (s *Store) List(ctx context.Context, cursor uint64, limit int64) ([]q.Rule, string, error) {
	if err := s.ready(ctx); err != nil {
		return nil, "", err
	}
	keys, next, err := s.client.Scan(ctx, cursor, s.prefix+"rule:*", limit).Result()
	if err != nil {
		return nil, "", err
	}
	items := make([]q.Rule, 0, len(keys))
	if len(keys) > 0 {
		values, err := s.client.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, "", err
		}
		for _, value := range values {
			if value == nil {
				continue
			} // A concurrent delete is not a corrupt rule.
			body, ok := value.(string)
			if !ok {
				return nil, "", ErrUnavailable
			}
			rule, err := decodeRule(body)
			if err != nil {
				return nil, "", err
			}
			items = append(items, rule)
		}
	}
	return items, strconv.FormatUint(next, 10), nil
}

type Usage struct {
	Matched bool `json:"matched"`
	q.Window
	Used      int64 `json:"used_tokens"`
	Remaining int64 `json:"remaining_tokens"`
}

// Compare the rule bytes rather than keeping an internal revision. A concurrent
// rule replacement retries the read; wrong Redis types still propagate errors.
var readUsage = redis.NewScript(`
if redis.call('GET',KEYS[1]) ~= 'ready' then return {'unavailable'} end
if redis.call('GET',KEYS[2]) ~= ARGV[1] then return {'retry'} end
if ARGV[3] ~= '1' then return {'ok','0'} end
return {'ok',redis.call('HGET',KEYS[3],ARGV[2]) or '0'}
`)

func (s *Store) Usage(ctx context.Context, service, hash, user string, ms int64, requireRule bool) (Usage, error) {
	id := q.Digest(service, hash)
	for attempt := 0; attempt < 4; attempt++ {
		if err := s.ready(ctx); err != nil {
			return Usage{}, err
		}
		body, err := s.client.Get(ctx, s.ruleKey(id)).Result()
		if err == redis.Nil {
			if requireRule {
				return Usage{}, ErrNotFound
			}
			return Usage{}, nil
		}
		if err != nil {
			return Usage{}, err
		}
		rule, err := decodeRule(body)
		if err != nil {
			return Usage{}, err
		}
		window, matched := q.FindWindow(rule, ms)
		if !matched {
			return Usage{}, nil
		}
		values, err := readUsage.Run(ctx, s.client, []string{s.prefix + "state", s.ruleKey(id), s.usedKey(id)}, body, usageField(user, window.StartMS), user != "" && (window.Limit != 0 || requireRule)).StringSlice()
		if err != nil {
			return Usage{}, err
		}
		if values[0] == "retry" {
			continue
		}
		if values[0] != "ok" || len(values) != 2 {
			return Usage{}, ErrUnavailable
		}
		used, err := strconv.ParseInt(values[1], 10, 64)
		if err != nil || used < 0 || strconv.FormatInt(used, 10) != values[1] {
			return Usage{}, ErrUnavailable
		}
		return Usage{Matched: true, Window: window, Used: used, Remaining: max(0, window.Limit-used)}, nil
	}
	return Usage{}, ErrUnavailable
}

var debit = redis.NewScript(`
local function valid(s)
 return #s <= 19 and (#s < 19 or s <= '9223372036854775807')
  and (s == '0' or string.match(s,'^[1-9][0-9]*$'))
end
if redis.call('GET',KEYS[1]) ~= 'ready' then return 'unavailable' end
local seen = redis.call('GET',KEYS[4])
if seen then
 if seen == ARGV[1] then return 'already_applied' end
 return 'conflict'
end
if redis.call('GET',KEYS[2]) ~= ARGV[2] then return 'retry' end
local used = redis.call('HGET',KEYS[3],ARGV[3]) or '0'
local add = ARGV[4]
if not valid(used) or not valid(add) then return 'invalid_or_overflow' end
local i,j,carry = #used,#add,0
local total = ''
while i > 0 or j > 0 or carry > 0 do
 local sum = (i > 0 and string.byte(used,i)-48 or 0)
  + (j > 0 and string.byte(add,j)-48 or 0) + carry
 total = string.char(48+sum%10)..total
 i,j,carry = i-1,j-1,math.floor(sum/10)
end
if not valid(total) then return 'invalid_or_overflow' end
redis.call('HSET',KEYS[3],ARGV[3],total)
redis.call('SET',KEYS[4],ARGV[1])
return 'applied'
`)

type Submission struct {
	ID        string
	StartedMS int64
	Charge    q.Charge
}

func (s *Store) Settle(ctx context.Context, submission Submission) (string, error) {
	c := submission.Charge
	if submission.ID == "" || submission.StartedMS <= 0 || c.Resolution != "pending_rule" ||
		!ValidKeyHash(c.APIKeyHash) || upstreamservice.ValidateService(c.Service, 1) != nil ||
		c.UserID == "" || c.Input < 0 || c.Output < 0 || c.Input > math.MaxInt64-c.Output {
		return "", ErrUnavailable
	}
	id := q.Digest(c.Service, c.APIKeyHash)
	// The immutable payload fingerprint excludes the mutable rule and window.
	digest := q.Digest("charge-v2", c.Service, c.APIKeyHash, c.UserID, strconv.FormatInt(submission.StartedMS, 10), strconv.FormatInt(c.Input, 10), strconv.FormatInt(c.Output, 10))
	for attempt := 0; attempt < 4; attempt++ {
		if err := s.ready(ctx); err != nil {
			return "", err
		}
		body, err := s.client.Get(ctx, s.ruleKey(id)).Result()
		if err == redis.Nil {
			return "no_rule", nil
		}
		if err != nil {
			return "", err
		}
		rule, err := decodeRule(body)
		if err != nil {
			return "", err
		}
		window, matched := q.FindWindow(rule, submission.StartedMS)
		if !matched {
			return "no_rule", nil
		}
		result, err := debit.Run(ctx, s.client, []string{s.prefix + "state", s.ruleKey(id), s.usedKey(id), s.prefix + "seen:" + submission.ID}, digest, body, usageField(c.UserID, window.StartMS), strconv.FormatInt(c.Input+c.Output, 10)).Text()
		if err != nil {
			return "", err
		}
		if result == "retry" {
			continue
		}
		if result == "unavailable" {
			return "", ErrUnavailable
		}
		return result, nil
	}
	return "", ErrUnavailable
}
