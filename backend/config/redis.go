package config

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

var RedisClient *redis.Client
var redisAvailable bool

const (
	TTLQuizState          = 2 * time.Hour
	TTLLeaderboard        = 2 * time.Hour
	TTLSubmitted          = 1 * time.Hour
	TTLConnected          = 1 * time.Hour
	MaxLeaderboardEntries = int64(100)
)

func ConnectRedis() error {
	if AppConfig.RedisDisabled {
		log.Println("[Redis] Disabled via env")
		return nil
	}

	RedisClient = redis.NewClient(&redis.Options{
		Addr:         fmt.Sprintf("%s:%d", AppConfig.RedisHost, AppConfig.RedisPort),
		Username:     AppConfig.RedisUsername,
		Password:     AppConfig.RedisPassword,
		DB:           0,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		PoolSize:     10,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := RedisClient.Ping(ctx).Err(); err != nil {
		log.Printf("[Redis] Not available: %v - single-server mode", err)
		RedisClient = nil
		return nil
	}

	redisAvailable = true
	log.Println("[Redis] Connected (25MB optimized mode)")
	return nil
}

func IsRedisAvailable() bool {
	return redisAvailable && RedisClient != nil
}

// Quiz2Redis operations
type Quiz2RedisOps struct{}

var Quiz2Redis = &Quiz2RedisOps{}

func (r *Quiz2RedisOps) key(quizID, suffix string) string {
	return fmt.Sprintf("q2:%s:%s", quizID, suffix)
}

func (r *Quiz2RedisOps) teamOffset(teamID string) int64 {
	h := sha256.Sum256([]byte(teamID))
	return int64(h[0])<<12 | int64(h[1])<<4 | int64(h[2]>>4)
}

type QuizState struct {
	Status             string `json:"st"`
	CurrentQuestionIdx int    `json:"qi"`
	QuestionStartedAt  string `json:"qs,omitempty"`
	AutoAdvance        int    `json:"aa"`
}

func (r *Quiz2RedisOps) SetQuizState(ctx context.Context, quizID string, status string, questionIdx int, startedAt time.Time, autoAdvance bool) error {
	if !IsRedisAvailable() {
		return nil
	}
	aa := 0
	if autoAdvance {
		aa = 1
	}
	state := QuizState{
		Status:             status,
		CurrentQuestionIdx: questionIdx,
		QuestionStartedAt:  startedAt.Format(time.RFC3339),
		AutoAdvance:        aa,
	}
	data, _ := json.Marshal(state)
	return RedisClient.Set(ctx, r.key(quizID, "s"), data, TTLQuizState).Err()
}

func (r *Quiz2RedisOps) GetQuizState(ctx context.Context, quizID string) (*QuizState, error) {
	if !IsRedisAvailable() {
		return nil, nil
	}
	data, err := RedisClient.Get(ctx, r.key(quizID, "s")).Bytes()
	if err != nil {
		return nil, nil
	}
	var state QuizState
	json.Unmarshal(data, &state)
	return &state, nil
}

// leaderboardTrimRange returns the inclusive Redis ZREMRANGEBYRANK bounds that
// drop the lowest-scoring entries while retaining the top maxEntries scores.
// Redis sorted sets are ordered ascending by score (rank 0 = lowest, -1 = highest),
// so removing [0, -(maxEntries+1)] keeps ranks [-maxEntries, -1].
func leaderboardTrimRange(maxEntries int64) (start, stop int64) {
	if maxEntries <= 0 {
		return 0, -1
	}
	return 0, -(maxEntries + 1)
}

func (r *Quiz2RedisOps) UpdateLeaderboard(ctx context.Context, quizID, teamID string, score float64) error {
	if !IsRedisAvailable() {
		return nil
	}
	key := r.key(quizID, "lb")
	trimStart, trimStop := leaderboardTrimRange(MaxLeaderboardEntries)
	pipe := RedisClient.TxPipeline()
	pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: teamID})
	pipe.ZRemRangeByRank(ctx, key, trimStart, trimStop)
	pipe.Expire(ctx, key, TTLLeaderboard)
	_, err := pipe.Exec(ctx)
	return err
}

func (r *Quiz2RedisOps) GetLeaderboard(ctx context.Context, quizID string, limit int64) ([]redis.Z, error) {
	if !IsRedisAvailable() {
		return nil, nil
	}
	if limit <= 0 {
		return []redis.Z{}, nil
	}
	if limit > MaxLeaderboardEntries {
		limit = MaxLeaderboardEntries
	}
	return RedisClient.ZRevRangeWithScores(ctx, r.key(quizID, "lb"), 0, limit-1).Result()
}

func (r *Quiz2RedisOps) MarkAnswerSubmitted(ctx context.Context, quizID, teamID string, questionIdx int) (bool, error) {
	if !IsRedisAvailable() {
		return true, nil
	}
	key := r.key(quizID, fmt.Sprintf("a%d", questionIdx))
	offset := r.teamOffset(teamID)

	wasSet, err := RedisClient.GetBit(ctx, key, offset).Result()
	if err != nil {
		return true, nil
	}
	if wasSet == 1 {
		return false, nil
	}

	pipe := RedisClient.Pipeline()
	pipe.SetBit(ctx, key, offset, 1)
	pipe.Expire(ctx, key, TTLSubmitted)
	pipe.Exec(ctx)
	return true, nil
}

func (r *Quiz2RedisOps) HasSubmittedAnswer(ctx context.Context, quizID, teamID string, questionIdx int) bool {
	if !IsRedisAvailable() {
		return false
	}
	key := r.key(quizID, fmt.Sprintf("a%d", questionIdx))
	val, _ := RedisClient.GetBit(ctx, key, r.teamOffset(teamID)).Result()
	return val == 1
}

func (r *Quiz2RedisOps) AddConnectedTeam(ctx context.Context, quizID, teamID, socketID string) error {
	if !IsRedisAvailable() {
		return nil
	}
	key := r.key(quizID, "c")
	// Store full socket ID for session tracking
	pipe := RedisClient.Pipeline()
	pipe.HSet(ctx, key, teamID, socketID)
	pipe.Expire(ctx, key, TTLConnected)
	_, err := pipe.Exec(ctx)
	return err
}

// GetTeamSocket returns the socket ID for a team connected to a quiz
func (r *Quiz2RedisOps) GetTeamSocket(ctx context.Context, quizID, teamID string) (string, error) {
	if !IsRedisAvailable() {
		return "", nil
	}
	return RedisClient.HGet(ctx, r.key(quizID, "c"), teamID).Result()
}

func (r *Quiz2RedisOps) RemoveConnectedTeam(ctx context.Context, quizID, teamID string) error {
	if !IsRedisAvailable() {
		return nil
	}
	return RedisClient.HDel(ctx, r.key(quizID, "c"), teamID).Err()
}

func (r *Quiz2RedisOps) GetConnectedCount(ctx context.Context, quizID string) (int64, error) {
	if !IsRedisAvailable() {
		return 0, nil
	}
	return RedisClient.HLen(ctx, r.key(quizID, "c")).Result()
}

func (r *Quiz2RedisOps) CleanupQuiz(ctx context.Context, quizID string) error {
	if !IsRedisAvailable() {
		return nil
	}
	pattern := fmt.Sprintf("q2:%s:*", quizID)
	iter := RedisClient.Scan(ctx, 0, pattern, 100).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if len(keys) > 0 {
		RedisClient.Del(ctx, keys...)
		log.Printf("[Redis] Cleaned up %d keys for quiz %s", len(keys), quizID)
	}
	return nil
}
