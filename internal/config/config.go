// Package config is the single reader of process environment variables.
// It resolves them into a value-type Config, applies the defaults documented
// in SYSTEM_DESIGN.md section 13, validates the result and fails fast on the
// first malformed or missing value. Nothing else in the codebase reads env.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

// Environment names accepted by APP_ENV.
const (
	EnvDev  = "dev"
	EnvProd = "prod"
)

var (
	validEnvs      = []string{EnvDev, EnvProd}
	validLogLevels = []string{"debug", "info", "warn", "error"}
)

// Config is the fully resolved runtime configuration of both binaries.
// Sections mirror the grouping of SYSTEM_DESIGN.md section 13.
type Config struct {
	App       AppConfig
	HTTP      HTTPConfig
	CORS      CORSConfig
	Limits    LimitsConfig
	RateLimit RateLimitConfig
	Postgres  PostgresConfig
	S3        S3Config
	NATS      NATSConfig
	Worker    WorkerConfig
	Processor ProcessorConfig
	OTel      OTelConfig
}

// AppConfig holds process-wide identity and logging settings.
type AppConfig struct {
	Env         string `env:"APP_ENV" envDefault:"dev"`
	LogLevel    string `env:"LOG_LEVEL" envDefault:"info"`
	ServiceName string `env:"SERVICE_NAME" envDefault:"payload-api"`
}

// HTTPConfig holds the API server's listener and timeout settings.
type HTTPConfig struct {
	Port            int           `env:"HTTP_PORT" envDefault:"8080"`
	ReadTimeout     time.Duration `env:"HTTP_READ_TIMEOUT" envDefault:"30s"`
	WriteTimeout    time.Duration `env:"HTTP_WRITE_TIMEOUT" envDefault:"30s"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"30s"`
	TrustedProxies  []string      `env:"TRUSTED_PROXIES" envSeparator:"," envDefault:"10.0.0.0/8"`

	// ShutdownDelay is how long the server keeps serving after /readyz starts
	// answering 503 (SYSTEM_DESIGN.md 10.5). It has to outlast the interval a
	// load balancer needs to notice the failing probe, or a rolling update
	// drops the requests still being routed to the terminating pod.
	ShutdownDelay time.Duration `env:"SHUTDOWN_DELAY" envDefault:"5s"`

	// ReadyzTimeout bounds the whole readiness check, whose dependency probes
	// run in parallel (SYSTEM_DESIGN.md 9.6).
	ReadyzTimeout time.Duration `env:"READYZ_TIMEOUT" envDefault:"2s"`

	// PollRetryAfter is the Retry-After hint sent with an unfinished job
	// (SYSTEM_DESIGN.md 6.3), telling a polling client how long to wait.
	PollRetryAfter time.Duration `env:"POLL_RETRY_AFTER" envDefault:"2s"`

	// ProblemBaseURL roots the "type" URI of every error response
	// (SYSTEM_DESIGN.md 6.4). RFC 9457 wants a URI that documents the error
	// kind, and where those documents live depends on the deployment.
	ProblemBaseURL string `env:"PROBLEM_BASE_URL" envDefault:"https://docs.example.com/errors"`
}

// Addr returns the listen address of the API server.
func (c HTTPConfig) Addr() string { return fmt.Sprintf(":%d", c.Port) }

// CORSConfig holds the browser access policy. The default is deny: no origin
// is allowed until one is configured (SYSTEM_DESIGN.md section 11).
type CORSConfig struct {
	AllowedOrigins []string      `env:"CORS_ALLOWED_ORIGINS" envSeparator:","`
	AllowedMethods []string      `env:"CORS_ALLOWED_METHODS" envSeparator:"," envDefault:"GET,POST,OPTIONS"`
	AllowedHeaders []string      `env:"CORS_ALLOWED_HEADERS" envSeparator:"," envDefault:"Content-Type,Idempotency-Key,X-Request-Id"`
	MaxAge         time.Duration `env:"CORS_MAX_AGE" envDefault:"10m"`
}

// Enabled reports whether any origin may talk to the API from a browser.
func (c CORSConfig) Enabled() bool { return len(c.AllowedOrigins) > 0 }

// LimitsConfig holds payload size limits, the MIME whitelists and the bounds
// of a job listing page.
type LimitsConfig struct {
	MaxUploadBytes      int64    `env:"MAX_UPLOAD_BYTES" envDefault:"536870912"`
	MaxTextBytes        int64    `env:"MAX_TEXT_BYTES" envDefault:"1048576"`
	AllowedMIMEDocument []string `env:"ALLOWED_MIME_DOCUMENT" envSeparator:"," envDefault:"application/pdf,application/msword,text/plain"`
	AllowedMIMEImage    []string `env:"ALLOWED_MIME_IMAGE" envSeparator:"," envDefault:"image/jpeg,image/png,image/webp,image/gif"`
	AllowedMIMEVideo    []string `env:"ALLOWED_MIME_VIDEO" envSeparator:"," envDefault:"video/mp4,video/quicktime,video/webm"`

	// ListDefaultLimit is the page size of GET /api/v1/jobs when the client
	// asks for none; ListMaxLimit caps what it may ask for, so a single query
	// cannot walk the whole table.
	ListDefaultLimit int `env:"LIST_DEFAULT_LIMIT" envDefault:"20"`
	ListMaxLimit     int `env:"LIST_MAX_LIMIT" envDefault:"100"`
}

// RateLimitConfig holds the per-IP token bucket parameters.
//
// Creating a job costs an upload, a database write and a publish, so it gets
// a tighter bucket of its own than the read endpoints (SYSTEM_DESIGN.md 6.6).
type RateLimitConfig struct {
	RPS   int `env:"RATE_LIMIT_RPS" envDefault:"10"`
	Burst int `env:"RATE_LIMIT_BURST" envDefault:"20"`

	CreateRPS   int `env:"RATE_LIMIT_CREATE_RPS" envDefault:"2"`
	CreateBurst int `env:"RATE_LIMIT_CREATE_BURST" envDefault:"5"`

	// IdleTTL is how long an inactive client's bucket is kept. Without it the
	// per-IP map is an unbounded allocation driven by request traffic.
	IdleTTL time.Duration `env:"RATE_LIMIT_IDLE_TTL" envDefault:"10m"`
}

// PostgresConfig holds the DSN and connection pool settings.
type PostgresConfig struct {
	DSN             string        `env:"POSTGRES_DSN,required,notEmpty"`
	MaxOpenConns    int           `env:"DB_MAX_OPEN_CONNS" envDefault:"25"`
	MaxIdleConns    int           `env:"DB_MAX_IDLE_CONNS" envDefault:"5"`
	ConnMaxLifetime time.Duration `env:"DB_CONN_MAX_LIFETIME" envDefault:"30m"`
}

// S3Config holds the MinIO / S3 connection and presign settings.
//
// Endpoint and PublicEndpoint are host[:port] pairs without a scheme — the
// transport is chosen by UseSSL, as the S3 client expects.
type S3Config struct {
	Endpoint  string `env:"S3_ENDPOINT,required,notEmpty"`
	AccessKey string `env:"S3_ACCESS_KEY,required,notEmpty"`
	SecretKey string `env:"S3_SECRET_KEY,required,notEmpty"`
	Bucket    string `env:"S3_BUCKET,required,notEmpty"`
	UseSSL    bool   `env:"S3_USE_SSL" envDefault:"false"`

	// Region must be set even against MinIO, which has only one: knowing it
	// upfront saves the S3 client a GetBucketLocation round trip before
	// every signature — a request the presigning client, pointed at the
	// public endpoint, may not even be able to make from inside the cluster.
	Region string `env:"S3_REGION" envDefault:"us-east-1"`

	// PublicEndpoint is the host presigned URLs must point at when the
	// storage is reachable under a different name from outside the cluster
	// (in Compose the API answers on localhost while the object store is
	// only "minio:9000" internally). Empty means "same as Endpoint".
	PublicEndpoint string `env:"S3_PUBLIC_ENDPOINT"`

	PresignTTL time.Duration `env:"S3_PRESIGN_TTL" envDefault:"15m"`

	// PartSize bounds the memory a single streaming upload may hold: the S3
	// client buffers one part at a time when the payload length is unknown.
	PartSize int64 `env:"S3_PART_SIZE" envDefault:"16777216"`
}

// S3 part size bounds imposed by the S3 multipart API.
const (
	minS3PartSize = 5 * 1024 * 1024
	maxS3PartSize = 5 * 1024 * 1024 * 1024
)

// PresignEndpoint returns the host presigned URLs must point at, falling
// back to the internal endpoint when no public one is configured.
func (c S3Config) PresignEndpoint() string {
	if c.PublicEndpoint != "" {
		return c.PublicEndpoint
	}
	return c.Endpoint
}

// NATSConfig holds the JetStream connection, stream and consumer settings.
// The fields beyond SYSTEM_DESIGN.md section 13 carry the stream and consumer
// parameters of section 7.1, which the design fixes as numbers in prose; the
// reasoning behind exposing them is in docs/adr/0011.
type NATSConfig struct {
	URL        string        `env:"NATS_URL,required,notEmpty"`
	Stream     string        `env:"NATS_STREAM" envDefault:"PAYLOADS"`
	DLQStream  string        `env:"NATS_DLQ_STREAM" envDefault:"PAYLOADS_DLQ"`
	Consumer   string        `env:"NATS_CONSUMER" envDefault:"worker-durable"`
	AckWait    time.Duration `env:"NATS_ACK_WAIT" envDefault:"120s"`
	MaxDeliver int           `env:"NATS_MAX_DELIVER" envDefault:"5"`

	// SubjectPrefix roots both subject spaces: "<prefix>.process.<type>" for
	// work and "<prefix>.dlq" for what could not be processed. It travels
	// with the stream names so that two installations sharing one NATS
	// cluster stay isolated in the subject space as well.
	SubjectPrefix string `env:"NATS_SUBJECT_PREFIX" envDefault:"payloads"`

	// StreamReplicas is 1 in Compose and 3 in Kubernetes (section 7.1) — the
	// one stream parameter that genuinely differs between environments.
	StreamReplicas int `env:"NATS_STREAM_REPLICAS" envDefault:"1"`

	StreamMaxAge time.Duration `env:"NATS_STREAM_MAX_AGE" envDefault:"24h"`
	DLQMaxAge    time.Duration `env:"NATS_DLQ_MAX_AGE" envDefault:"168h"`

	// DedupWindow is how long JetStream remembers a Nats-Msg-Id and silently
	// drops a repeat of it.
	DedupWindow time.Duration `env:"NATS_DEDUP_WINDOW" envDefault:"2m"`

	// MaxAckPending bounds how many messages the durable consumer may have
	// in flight across all worker replicas.
	MaxAckPending int `env:"NATS_MAX_ACK_PENDING" envDefault:"256"`

	// Backoff is the redelivery delay per attempt. It must be shorter than
	// MaxDeliver: JetStream rejects a consumer whose backoff table leaves no
	// room for a final attempt, and the last entry repeats for the attempts
	// beyond the table.
	Backoff []time.Duration `env:"NATS_BACKOFF" envSeparator:"," envDefault:"5s,15s,60s,300s"`

	// HeartbeatInterval is how often a worker processing a job calls
	// InProgress to keep its delivery alive. It has to stay well below
	// EffectiveAckWait, or JetStream redelivers a message still being worked
	// on — which with a backoff table means below the first backoff entry,
	// not below AckWait.
	HeartbeatInterval time.Duration `env:"NATS_HEARTBEAT_INTERVAL" envDefault:"2s"`

	ConnectTimeout time.Duration `env:"NATS_CONNECT_TIMEOUT" envDefault:"10s"`
	ReconnectWait  time.Duration `env:"NATS_RECONNECT_WAIT" envDefault:"2s"`
}

// EffectiveAckWait reports the redelivery timeout the broker will actually
// apply to the durable consumer.
//
// JetStream overrides a consumer's ack_wait with the first entry of its
// backoff table, so the configured NATS_ACK_WAIT only takes effect when
// NATS_BACKOFF is empty. Everything that has to outlast the ack window — the
// heartbeat above all — must be measured against this value rather than
// against AckWait. See docs/adr/0011.
func (c NATSConfig) EffectiveAckWait() time.Duration {
	if len(c.Backoff) > 0 {
		return c.Backoff[0]
	}
	return c.AckWait
}

// Maximum sane JetStream replica count (the server's own hard limit).
const maxNATSStreamReplicas = 5

// WorkerConfig holds the consumer's concurrency settings and probe listener.
// HTTPPort serves only /healthz, /readyz and /metrics (SYSTEM_DESIGN 9.6).
type WorkerConfig struct {
	Concurrency int `env:"WORKER_CONCURRENCY" envDefault:"8"`
	FetchBatch  int `env:"WORKER_FETCH_BATCH" envDefault:"16"`
	HTTPPort    int `env:"WORKER_HTTP_PORT" envDefault:"8081"`

	// DrainTimeout is how long a stopping worker keeps working on the messages
	// already in flight before their contexts are cancelled and the messages
	// are left for redelivery. It is separate from SHUTDOWN_TIMEOUT because the
	// two services stop different things: an unfinished API request lives for
	// seconds, a video job for tens of them. See docs/adr/0015.
	DrainTimeout time.Duration `env:"WORKER_DRAIN_TIMEOUT" envDefault:"45s"`

	// QueueDepthInterval is how often the worker asks the broker how many
	// messages are still waiting, which is what feeds queue_pending_messages.
	// It costs one request per tick per replica, so it is a knob rather than a
	// constant. See docs/adr/0016.
	QueueDepthInterval time.Duration `env:"QUEUE_DEPTH_INTERVAL" envDefault:"15s"`
}

// Addr returns the listen address of the worker's probe server.
func (c WorkerConfig) Addr() string { return fmt.Sprintf(":%d", c.HTTPPort) }

// ProcessorConfig holds the external processing service client settings.
//
// The MOCK_* rates drive the X-Mock-Scenario header sent to WireMock; all
// zeroes make the mock's behaviour fully deterministic. They are shares of one
// draw rather than independent probabilities — a request carries at most one
// scenario header — so together they may not exceed 1. See docs/adr/0014.
type ProcessorConfig struct {
	BaseURL     string        `env:"PROCESSOR_BASE_URL,required,notEmpty"`
	Timeout     time.Duration `env:"PROCESSOR_TIMEOUT" envDefault:"30s"`
	FailureRate float64       `env:"MOCK_FAILURE_RATE" envDefault:"0.10"`
	TimeoutRate float64       `env:"MOCK_TIMEOUT_RATE" envDefault:"0.05"`
	SlowRate    float64       `env:"MOCK_SLOW_RATE" envDefault:"0.10"`

	// RejectRate drives the fourth scenario of SYSTEM_DESIGN.md 8.3, the one
	// the document describes but gives no variable for: a 422 that must never
	// be retried. Its default is 0, so nothing changes unless it is asked for.
	RejectRate float64 `env:"MOCK_REJECT_RATE" envDefault:"0"`

	// MaxResponseBytes caps the result body the worker will read. The response
	// is stored whole in jobs.result, so an unbounded one is both a memory and
	// a database problem.
	MaxResponseBytes int64 `env:"PROCESSOR_MAX_RESPONSE_BYTES" envDefault:"1048576"`

	// MaxIdleConnsPerHost sizes the connection pool. The default transport
	// keeps 2 idle connections per host, which makes every worker goroutine
	// beyond the second reconnect on each job.
	MaxIdleConnsPerHost int `env:"PROCESSOR_MAX_IDLE_CONNS_PER_HOST" envDefault:"32"`
}

// rateSumTolerance absorbs the rounding error of summing four decimal
// fractions that binary floating point cannot represent exactly.
const rateSumTolerance = 1e-9

// ScenarioRatesSum reports how much of the [0,1) draw the failure scenarios
// claim between them. The remainder is the share of requests that reach the
// processor without a scenario header.
func (c ProcessorConfig) ScenarioRatesSum() float64 {
	return c.FailureRate + c.TimeoutRate + c.SlowRate + c.RejectRate
}

// OTelConfig holds the OpenTelemetry exporter and sampler settings.
type OTelConfig struct {
	Endpoint         string  `env:"OTEL_EXPORTER_OTLP_ENDPOINT" envDefault:"http://otel-collector:4317"`
	ServiceName      string  `env:"OTEL_SERVICE_NAME" envDefault:"payload-api"`
	TracesSampler    string  `env:"OTEL_TRACES_SAMPLER" envDefault:"parentbased_traceidratio"`
	TracesSamplerArg float64 `env:"OTEL_TRACES_SAMPLER_ARG" envDefault:"1.0"`
}

// Load resolves Config from the process environment and validates it.
// It never panics; every failure is returned as an error so callers can
// report it and exit.
func Load() (Config, error) {
	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return Config{}, fmt.Errorf("config: parse environment: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate reports every semantic problem in the resolved configuration at
// once, so a misconfigured deployment is diagnosed in a single restart.
func (c Config) Validate() error {
	var errs []error

	if !slices.Contains(validEnvs, c.App.Env) {
		errs = append(errs, fmt.Errorf("config: APP_ENV %q must be one of %s", c.App.Env, strings.Join(validEnvs, ", ")))
	}
	if !slices.Contains(validLogLevels, c.App.LogLevel) {
		errs = append(errs, fmt.Errorf("config: LOG_LEVEL %q must be one of %s", c.App.LogLevel, strings.Join(validLogLevels, ", ")))
	}
	if c.App.ServiceName == "" {
		errs = append(errs, errors.New("config: SERVICE_NAME must not be empty"))
	}

	errs = append(errs,
		validatePort("HTTP_PORT", c.HTTP.Port),
		validatePositiveDuration("HTTP_READ_TIMEOUT", c.HTTP.ReadTimeout),
		validatePositiveDuration("HTTP_WRITE_TIMEOUT", c.HTTP.WriteTimeout),
		validatePositiveDuration("SHUTDOWN_TIMEOUT", c.HTTP.ShutdownTimeout),
		validatePositiveDuration("SHUTDOWN_DELAY", c.HTTP.ShutdownDelay),
		validatePositiveDuration("READYZ_TIMEOUT", c.HTTP.ReadyzTimeout),
		validatePositiveDuration("POLL_RETRY_AFTER", c.HTTP.PollRetryAfter),
		validateURL("PROBLEM_BASE_URL", c.HTTP.ProblemBaseURL),

		validatePositive("MAX_UPLOAD_BYTES", c.Limits.MaxUploadBytes),
		validatePositive("MAX_TEXT_BYTES", c.Limits.MaxTextBytes),
		validateNonEmptyList("ALLOWED_MIME_DOCUMENT", c.Limits.AllowedMIMEDocument),
		validateNonEmptyList("ALLOWED_MIME_IMAGE", c.Limits.AllowedMIMEImage),
		validateNonEmptyList("ALLOWED_MIME_VIDEO", c.Limits.AllowedMIMEVideo),
		validatePositive("LIST_DEFAULT_LIMIT", c.Limits.ListDefaultLimit),
		validatePositive("LIST_MAX_LIMIT", c.Limits.ListMaxLimit),

		validatePositive("RATE_LIMIT_RPS", c.RateLimit.RPS),
		validatePositive("RATE_LIMIT_BURST", c.RateLimit.Burst),
		validatePositive("RATE_LIMIT_CREATE_RPS", c.RateLimit.CreateRPS),
		validatePositive("RATE_LIMIT_CREATE_BURST", c.RateLimit.CreateBurst),
		validatePositiveDuration("RATE_LIMIT_IDLE_TTL", c.RateLimit.IdleTTL),

		validateNonEmptyList("CORS_ALLOWED_METHODS", c.CORS.AllowedMethods),
		validatePositiveDuration("CORS_MAX_AGE", c.CORS.MaxAge),

		validatePositive("DB_MAX_OPEN_CONNS", c.Postgres.MaxOpenConns),
		validatePositiveDuration("DB_CONN_MAX_LIFETIME", c.Postgres.ConnMaxLifetime),

		validateHostPort("S3_ENDPOINT", c.S3.Endpoint, false),
		validateHostPort("S3_PUBLIC_ENDPOINT", c.S3.PublicEndpoint, true),
		validatePositiveDuration("S3_PRESIGN_TTL", c.S3.PresignTTL),
		validateRange("S3_PART_SIZE", c.S3.PartSize, minS3PartSize, maxS3PartSize),

		validateNATSURL("NATS_URL", c.NATS.URL),
		validateNATSName("NATS_SUBJECT_PREFIX", c.NATS.SubjectPrefix),
		validatePositiveDuration("NATS_ACK_WAIT", c.NATS.AckWait),
		validatePositive("NATS_MAX_DELIVER", c.NATS.MaxDeliver),
		validateRange("NATS_STREAM_REPLICAS", c.NATS.StreamReplicas, 1, maxNATSStreamReplicas),
		validatePositiveDuration("NATS_STREAM_MAX_AGE", c.NATS.StreamMaxAge),
		validatePositiveDuration("NATS_DLQ_MAX_AGE", c.NATS.DLQMaxAge),
		validatePositiveDuration("NATS_DEDUP_WINDOW", c.NATS.DedupWindow),
		validatePositive("NATS_MAX_ACK_PENDING", c.NATS.MaxAckPending),
		validatePositiveDuration("NATS_HEARTBEAT_INTERVAL", c.NATS.HeartbeatInterval),
		validatePositiveDuration("NATS_CONNECT_TIMEOUT", c.NATS.ConnectTimeout),
		validatePositiveDuration("NATS_RECONNECT_WAIT", c.NATS.ReconnectWait),
		validateBackoff("NATS_BACKOFF", c.NATS.Backoff, c.NATS.MaxDeliver),

		validatePositive("WORKER_CONCURRENCY", c.Worker.Concurrency),
		validatePositive("WORKER_FETCH_BATCH", c.Worker.FetchBatch),
		validatePort("WORKER_HTTP_PORT", c.Worker.HTTPPort),
		validatePositiveDuration("WORKER_DRAIN_TIMEOUT", c.Worker.DrainTimeout),
		validatePositiveDuration("QUEUE_DEPTH_INTERVAL", c.Worker.QueueDepthInterval),

		validateURL("PROCESSOR_BASE_URL", c.Processor.BaseURL),
		validatePositiveDuration("PROCESSOR_TIMEOUT", c.Processor.Timeout),
		validateRate("MOCK_FAILURE_RATE", c.Processor.FailureRate),
		validateRate("MOCK_TIMEOUT_RATE", c.Processor.TimeoutRate),
		validateRate("MOCK_SLOW_RATE", c.Processor.SlowRate),
		validateRate("MOCK_REJECT_RATE", c.Processor.RejectRate),
		validatePositive("PROCESSOR_MAX_RESPONSE_BYTES", c.Processor.MaxResponseBytes),
		validatePositive("PROCESSOR_MAX_IDLE_CONNS_PER_HOST", c.Processor.MaxIdleConnsPerHost),

		validateRate("OTEL_TRACES_SAMPLER_ARG", c.OTel.TracesSamplerArg),
	)

	if strings.TrimSpace(c.S3.Region) == "" {
		errs = append(errs, errors.New("config: S3_REGION must not be empty"))
	}
	if c.Postgres.MaxIdleConns < 0 {
		errs = append(errs, fmt.Errorf("config: DB_MAX_IDLE_CONNS %d must not be negative", c.Postgres.MaxIdleConns))
	}
	if c.Postgres.MaxIdleConns > c.Postgres.MaxOpenConns {
		errs = append(errs, fmt.Errorf("config: DB_MAX_IDLE_CONNS %d must not exceed DB_MAX_OPEN_CONNS %d",
			c.Postgres.MaxIdleConns, c.Postgres.MaxOpenConns))
	}
	if c.RateLimit.Burst < c.RateLimit.RPS {
		errs = append(errs, fmt.Errorf("config: RATE_LIMIT_BURST %d must not be lower than RATE_LIMIT_RPS %d",
			c.RateLimit.Burst, c.RateLimit.RPS))
	}
	if c.RateLimit.CreateBurst < c.RateLimit.CreateRPS {
		errs = append(errs, fmt.Errorf("config: RATE_LIMIT_CREATE_BURST %d must not be lower than RATE_LIMIT_CREATE_RPS %d",
			c.RateLimit.CreateBurst, c.RateLimit.CreateRPS))
	}
	// The create bucket is meant to be the stricter of the two; a wider one
	// would never be reached, since the global limiter runs first.
	if c.RateLimit.CreateRPS > c.RateLimit.RPS {
		errs = append(errs, fmt.Errorf("config: RATE_LIMIT_CREATE_RPS %d must not exceed RATE_LIMIT_RPS %d",
			c.RateLimit.CreateRPS, c.RateLimit.RPS))
	}
	if c.Limits.MaxTextBytes > c.Limits.MaxUploadBytes {
		errs = append(errs, fmt.Errorf("config: MAX_TEXT_BYTES %d must not exceed MAX_UPLOAD_BYTES %d",
			c.Limits.MaxTextBytes, c.Limits.MaxUploadBytes))
	}
	if c.Limits.ListDefaultLimit > c.Limits.ListMaxLimit {
		errs = append(errs, fmt.Errorf("config: LIST_DEFAULT_LIMIT %d must not exceed LIST_MAX_LIMIT %d",
			c.Limits.ListDefaultLimit, c.Limits.ListMaxLimit))
	}
	// A readiness check outliving the probe's own timeout reports nothing in
	// time to be useful, so it must stay inside the shutdown grace period.
	if c.HTTP.ReadyzTimeout >= c.HTTP.ShutdownTimeout {
		errs = append(errs, fmt.Errorf("config: READYZ_TIMEOUT %s must be shorter than SHUTDOWN_TIMEOUT %s",
			c.HTTP.ReadyzTimeout, c.HTTP.ShutdownTimeout))
	}
	for _, origin := range c.CORS.AllowedOrigins {
		errs = append(errs, validateCORSOrigin(origin))
	}
	// The four scenario rates share one draw over [0,1), so a sum above 1
	// leaves part of the scale claimed twice and the last scenarios silently
	// under-represented. Caught here rather than discovered on a dashboard.
	// The tolerance is what keeps 0.1+0.2+0.3+0.4 — which is 1.0000000000000002
	// in binary floating point — from being reported as a misconfiguration.
	if sum := c.Processor.ScenarioRatesSum(); sum > 1+rateSumTolerance {
		errs = append(errs, fmt.Errorf(
			"config: MOCK_FAILURE_RATE + MOCK_TIMEOUT_RATE + MOCK_SLOW_RATE + MOCK_REJECT_RATE is %v, which must not exceed 1", sum))
	}

	errs = append(errs,
		validateNATSName("NATS_STREAM", c.NATS.Stream),
		validateNATSName("NATS_DLQ_STREAM", c.NATS.DLQStream),
		validateNATSName("NATS_CONSUMER", c.NATS.Consumer),
	)
	if c.NATS.Stream == c.NATS.DLQStream {
		errs = append(errs, fmt.Errorf("config: NATS_STREAM and NATS_DLQ_STREAM must differ, both are %q", c.NATS.Stream))
	}
	// A duplicate window longer than the retention would have JetStream keep
	// message ids for messages the stream no longer holds.
	if c.NATS.DedupWindow > c.NATS.StreamMaxAge {
		errs = append(errs, fmt.Errorf("config: NATS_DEDUP_WINDOW %s must not exceed NATS_STREAM_MAX_AGE %s",
			c.NATS.DedupWindow, c.NATS.StreamMaxAge))
	}
	// The heartbeat only helps while it lands inside the ack window, and it
	// needs room for a missed beat: a single lost InProgress must not cost
	// the delivery. Measured against the effective ack wait, since a backoff
	// table silently replaces the configured one.
	if ackWait := c.NATS.EffectiveAckWait(); c.NATS.HeartbeatInterval*2 >= ackWait {
		errs = append(errs, fmt.Errorf(
			"config: NATS_HEARTBEAT_INTERVAL %s must be less than half the effective ack wait %s "+
				"(jetstream replaces NATS_ACK_WAIT with the first NATS_BACKOFF entry)",
			c.NATS.HeartbeatInterval, ackWait))
	}

	return errors.Join(errs...)
}

func validatePort(name string, port int) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("config: %s %d is out of range [1,65535]", name, port)
	}
	return nil
}

func validatePositive[T int | int64](name string, v T) error {
	if v <= 0 {
		return fmt.Errorf("config: %s %d must be greater than zero", name, v)
	}
	return nil
}

func validatePositiveDuration(name string, d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("config: %s %s must be greater than zero", name, d)
	}
	return nil
}

func validateRange[T int | int64](name string, v, minV, maxV T) error {
	if v < minV || v > maxV {
		return fmt.Errorf("config: %s %d is out of range [%d,%d]", name, v, minV, maxV)
	}
	return nil
}

// validateHostPort checks the "host" / "host:port" form the S3 client
// expects. A scheme is rejected explicitly: it is the most common way to
// misconfigure the endpoint, and the client's own error is unhelpful.
func validateHostPort(name, raw string, optional bool) error {
	if raw == "" {
		if optional {
			return nil
		}
		return fmt.Errorf("config: %s must not be empty", name)
	}
	if strings.Contains(raw, "://") {
		return fmt.Errorf("config: %s %q must be host[:port] without a scheme — use S3_USE_SSL to select https", name, raw)
	}
	if strings.ContainsAny(raw, "/? ") {
		return fmt.Errorf("config: %s %q must be host[:port] without a path", name, raw)
	}

	host := raw
	if h, port, err := net.SplitHostPort(raw); err == nil {
		host = h
		p, convErr := strconv.Atoi(port)
		if convErr != nil {
			return fmt.Errorf("config: %s %q has a non-numeric port", name, raw)
		}
		if err := validatePort(name+" port", p); err != nil {
			return err
		}
	}
	if host == "" {
		return fmt.Errorf("config: %s %q must contain a host", name, raw)
	}
	return nil
}

// validateNATSURL accepts the comma-separated cluster form the NATS client
// understands ("nats://a:4222,nats://b:4222") and rejects the schemes it does
// not, which is otherwise only discovered on the first connect attempt.
func validateNATSURL(name, raw string) error {
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			return fmt.Errorf("config: %s %q must not contain empty entries", name, raw)
		}
		u, err := url.Parse(item)
		if err != nil {
			return fmt.Errorf("config: %s %q is not a valid URL: %w", name, item, err)
		}
		if u.Scheme != "nats" && u.Scheme != "tls" && u.Scheme != "ws" && u.Scheme != "wss" {
			return fmt.Errorf("config: %s %q must use the nats, tls, ws or wss scheme", name, item)
		}
		if u.Host == "" {
			return fmt.Errorf("config: %s %q must contain a host", name, item)
		}
	}
	return nil
}

// validateNATSName enforces what JetStream accepts as a stream or consumer
// name: no dots, spaces, wildcards or path separators.
func validateNATSName(name, value string) error {
	if value == "" {
		return fmt.Errorf("config: %s must not be empty", name)
	}
	if strings.ContainsAny(value, ".*> /\\\t\n") {
		return fmt.Errorf("config: %s %q must not contain dots, wildcards, spaces or slashes", name, value)
	}
	return nil
}

// validateBackoff checks the redelivery table against the delivery limit:
// JetStream refuses a consumer whose backoff table is not shorter than
// max_deliver, since the table would then cover every attempt and leave the
// last delivery without one.
func validateBackoff(name string, table []time.Duration, maxDeliver int) error {
	if len(table) == 0 {
		return fmt.Errorf("config: %s must contain at least one delay", name)
	}
	for i, d := range table {
		if d <= 0 {
			return fmt.Errorf("config: %s entry %d (%s) must be greater than zero", name, i+1, d)
		}
	}
	if len(table) >= maxDeliver {
		return fmt.Errorf("config: %s has %d entries, which must stay below NATS_MAX_DELIVER %d",
			name, len(table), maxDeliver)
	}
	return nil
}

// validateCORSOrigin accepts the two forms a browser can ever match against:
// the wildcard, and a scheme://host[:port] origin without a path. A trailing
// slash is the classic misconfiguration — the browser never sends one, so the
// origin would silently never match.
func validateCORSOrigin(origin string) error {
	if origin == "*" {
		return nil
	}
	u, err := url.Parse(origin)
	if err != nil {
		return fmt.Errorf("config: CORS_ALLOWED_ORIGINS %q is not a valid origin: %w", origin, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("config: CORS_ALLOWED_ORIGINS %q must use the http or https scheme", origin)
	}
	if u.Host == "" {
		return fmt.Errorf("config: CORS_ALLOWED_ORIGINS %q must contain a host", origin)
	}
	if u.Path != "" || u.RawQuery != "" {
		return fmt.Errorf("config: CORS_ALLOWED_ORIGINS %q must be scheme://host[:port] without a path", origin)
	}
	return nil
}

func validateRate(name string, v float64) error {
	if v < 0 || v > 1 {
		return fmt.Errorf("config: %s %v is out of range [0,1]", name, v)
	}
	return nil
}

func validateNonEmptyList(name string, list []string) error {
	if len(list) == 0 {
		return fmt.Errorf("config: %s must contain at least one value", name)
	}
	for _, v := range list {
		if strings.TrimSpace(v) == "" {
			return fmt.Errorf("config: %s must not contain empty values", name)
		}
	}
	return nil
}

func validateURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("config: %s %q is not a valid URL: %w", name, raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("config: %s %q must use the http or https scheme", name, raw)
	}
	if u.Host == "" {
		return fmt.Errorf("config: %s %q must contain a host", name, raw)
	}
	return nil
}
