package common

import (
	"context"
	"log"

	"github.com/redis/go-redis/v9"
)

type Session struct {
	RedisClient *redis.Client
}

func (s *Session) Append(session_id string, user_id string) {
	err := s.RedisClient.Set(context.Background(), session_id, user_id, 0).Err()
	if err != nil {
		log.Fatalf("redis Set failed!")
	}
}
func (s *Session) Remove(session_id string) {
	err := s.RedisClient.Del(context.Background(), session_id).Err()
	if err != nil {
		log.Fatalf("redis Del failed!")
	}
}
func (s *Session) UserId(session_id string) string {
	val, err := s.RedisClient.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis Get failed!")
	}
	return val
}
