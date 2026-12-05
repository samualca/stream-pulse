package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/redis/go-redis/v9"
	"time"
)

var errEmpty = errors.New("stream has no observations")
var appendWindow = redis.NewScript(`
redis.call('RPUSH',KEYS[1],ARGV[1])
redis.call('LTRIM',KEYS[1],-51,-1)
redis.call('INCR',KEYS[2])
redis.call('DEL',KEYS[3])
return redis.call('LRANGE',KEYS[1],0,-1)`)
var snapshot = redis.NewScript(`
return {redis.call('GET',KEYS[2]) or '0',redis.call('LRANGE',KEYS[1],0,-1)}`)
var publish = redis.NewScript(`
if redis.call('GET',KEYS[1])==ARGV[1] then
 return redis.call('SET',KEYS[2],ARGV[2],'EX',60)
end
return 'superseded'`)

type storage struct{ db *redis.Client }

func keys(stream string) []string {
	prefix := "pulse:{" + stream + "}:"
	return []string{prefix + "history", prefix + "revision", prefix + "analysis"}
}
func (s storage) append(ctx context.Context, stream string, e Event) (Analysis, error) {
	value, err := json.Marshal(e)
	if err != nil {
		return Analysis{}, err
	}
	rows, err := appendWindow.Run(ctx, s.db, keys(stream), value).StringSlice()
	if err != nil {
		return Analysis{}, err
	}
	return analyze(rows)
}
func (s storage) read(ctx context.Context, stream string, cached bool) ([]byte, string, error) {
	k := keys(stream)
	if cached {
		v, err := s.db.Get(ctx, k[2]).Bytes()
		if err == nil {
			return v, "hit", nil
		}
		if !errors.Is(err, redis.Nil) {
			return nil, "error", err
		}
	}
	res, err := snapshot.Run(ctx, s.db, k[:2]).Slice()
	if err != nil {
		return nil, "error", err
	}
	raw := res[1].([]any)
	rows := make([]string, len(raw))
	for i, v := range raw {
		rows[i] = v.(string)
	}
	a, err := analyze(rows)
	if err != nil {
		return nil, "miss", err
	}
	data, err := json.Marshal(a)
	if err != nil {
		return nil, "error", err
	}
	if cached {
		if err = publish.Run(ctx, s.db, k[1:], fmt.Sprint(res[0]), data).Err(); err != nil {
			return nil, "error", err
		}
		return data, "miss", nil
	}
	return data, "bypass", nil
}
func (s storage) ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return s.db.Ping(ctx).Err()
}
