package config_test

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oooiik/payload-service/internal/config"
)

// requiredEnv lists the variables that have no default and therefore must be
// present for Load to succeed.
func requiredEnv() map[string]string {
	return map[string]string{
		"POSTGRES_DSN":       "postgres://app:app@postgres:5432/payloads?sslmode=disable",
		"S3_ENDPOINT":        "minio:9000",
		"S3_ACCESS_KEY":      "minioadmin",
		"S3_SECRET_KEY":      "minioadmin",
		"S3_BUCKET":          "payloads",
		"NATS_URL":           "nats://nats:4222",
		"PROCESSOR_BASE_URL": "http://wiremock:8080",
	}
}

// setEnv gives the test a clean environment: everything config reads is
// removed first, then the required variables and the given overrides are set.
func setEnv(t *testing.T, overrides map[string]string) {
	t.Helper()

	clearConfigEnv(t)
	for k, v := range requiredEnv() {
		t.Setenv(k, v)
	}
	for k, v := range overrides {
		t.Setenv(k, v)
	}
}

// clearConfigEnv unsets every variable Config declares, restoring it when the
// test ends.
//
// Without it these tests are not hermetic: `make test` includes and exports
// .env, so a developer's local settings decide what "the default" looks like —
// S3_PUBLIC_ENDPOINT alone is enough to fail the defaults test. The names are
// read from the struct tags rather than listed here, so a new variable is
// covered the moment it is declared.
func clearConfigEnv(t *testing.T) {
	t.Helper()

	for _, name := range envNames(reflect.TypeOf(config.Config{})) {
		value, ok := os.LookupEnv(name)
		if !ok {
			continue
		}
		require.NoError(t, os.Unsetenv(name))
		t.Cleanup(func() { require.NoError(t, os.Setenv(name, value)) })
	}
}

// envNames collects the variable names from the `env` struct tags of t and of
// every struct nested in it.
func envNames(t reflect.Type) []string {
	var names []string

	for i := range t.NumField() {
		field := t.Field(i)
		if field.Type.Kind() == reflect.Struct {
			names = append(names, envNames(field.Type)...)
			continue
		}
		// The tag carries options after the name: "NAME,required,notEmpty".
		if tag, ok := field.Tag.Lookup("env"); ok {
			if name, _, _ := strings.Cut(tag, ","); name != "" {
				names = append(names, name)
			}
		}
	}
	return names
}

func TestLoadAppliesDocumentedDefaults(t *testing.T) {
	setEnv(t, nil)

	cfg, err := config.Load()
	require.NoError(t, err)

	assert.Equal(t, config.EnvDev, cfg.App.Env)
	assert.Equal(t, "info", cfg.App.LogLevel)
	assert.Equal(t, "payload-api", cfg.App.ServiceName)

	assert.Equal(t, 8080, cfg.HTTP.Port)
	assert.Equal(t, ":8080", cfg.HTTP.Addr())
	assert.Equal(t, 30*time.Second, cfg.HTTP.ReadTimeout)
	assert.Equal(t, 30*time.Second, cfg.HTTP.WriteTimeout)
	assert.Equal(t, 30*time.Second, cfg.HTTP.ShutdownTimeout)

	assert.Equal(t, int64(536870912), cfg.Limits.MaxUploadBytes)
	assert.Equal(t, int64(1048576), cfg.Limits.MaxTextBytes)
	assert.Equal(t, []string{"image/jpeg", "image/png", "image/webp", "image/gif"}, cfg.Limits.AllowedMIMEImage)

	assert.Equal(t, 25, cfg.Postgres.MaxOpenConns)
	assert.Equal(t, 5, cfg.Postgres.MaxIdleConns)
	assert.Equal(t, 30*time.Minute, cfg.Postgres.ConnMaxLifetime)

	assert.False(t, cfg.S3.UseSSL)
	assert.Equal(t, 15*time.Minute, cfg.S3.PresignTTL)
	assert.Equal(t, int64(16777216), cfg.S3.PartSize)
	assert.Equal(t, "us-east-1", cfg.S3.Region)
	assert.Empty(t, cfg.S3.PublicEndpoint)
	assert.Equal(t, "minio:9000", cfg.S3.PresignEndpoint())

	assert.Equal(t, "PAYLOADS", cfg.NATS.Stream)
	assert.Equal(t, "PAYLOADS_DLQ", cfg.NATS.DLQStream)
	assert.Equal(t, "worker-durable", cfg.NATS.Consumer)
	assert.Equal(t, 120*time.Second, cfg.NATS.AckWait)
	assert.Equal(t, 5, cfg.NATS.MaxDeliver)
	assert.Equal(t, "payloads", cfg.NATS.SubjectPrefix)
	assert.Equal(t, 1, cfg.NATS.StreamReplicas)
	assert.Equal(t, 24*time.Hour, cfg.NATS.StreamMaxAge)
	assert.Equal(t, 168*time.Hour, cfg.NATS.DLQMaxAge)
	assert.Equal(t, 2*time.Minute, cfg.NATS.DedupWindow)
	assert.Equal(t, 256, cfg.NATS.MaxAckPending)
	assert.Equal(t, 2*time.Second, cfg.NATS.HeartbeatInterval)
	assert.Equal(t, 10*time.Second, cfg.NATS.ConnectTimeout)
	assert.Equal(t, 2*time.Second, cfg.NATS.ReconnectWait)
	assert.Equal(t, []time.Duration{
		5 * time.Second, 15 * time.Second, 60 * time.Second, 300 * time.Second,
	}, cfg.NATS.Backoff)

	// A backoff table replaces the configured ack wait on the server, so the
	// value the rest of the service reasons about is the first entry.
	assert.Equal(t, 5*time.Second, cfg.NATS.EffectiveAckWait())

	assert.Equal(t, 8, cfg.Worker.Concurrency)
	assert.Equal(t, 16, cfg.Worker.FetchBatch)
	assert.Equal(t, ":8081", cfg.Worker.Addr())
	// Phase 6 addition (docs/adr/0015): the worker drains longer than the API
	// shuts down, because its unit of work is longer.
	assert.Equal(t, 45*time.Second, cfg.Worker.DrainTimeout)

	assert.Equal(t, 30*time.Second, cfg.Processor.Timeout)
	assert.InDelta(t, 0.10, cfg.Processor.FailureRate, 1e-9)
	assert.InDelta(t, 0.05, cfg.Processor.TimeoutRate, 1e-9)
	assert.InDelta(t, 0.10, cfg.Processor.SlowRate, 1e-9)
	// Phase 5 additions (docs/adr/0014). The reject scenario is off by
	// default: it exists for e2e coverage of the non-retryable branch, not for
	// everyday traffic.
	assert.Zero(t, cfg.Processor.RejectRate)
	assert.InDelta(t, 0.25, cfg.Processor.ScenarioRatesSum(), 1e-9)
	assert.Equal(t, int64(1048576), cfg.Processor.MaxResponseBytes)
	assert.Equal(t, 32, cfg.Processor.MaxIdleConnsPerHost)

	assert.Equal(t, "parentbased_traceidratio", cfg.OTel.TracesSampler)
	assert.InDelta(t, 1.0, cfg.OTel.TracesSamplerArg, 1e-9)

	// Phase 4 additions (docs/adr/0012).
	assert.Equal(t, 5*time.Second, cfg.HTTP.ShutdownDelay)
	assert.Equal(t, 2*time.Second, cfg.HTTP.ReadyzTimeout)
	assert.Equal(t, 2*time.Second, cfg.HTTP.PollRetryAfter)
	assert.Equal(t, "https://docs.example.com/errors", cfg.HTTP.ProblemBaseURL)
	assert.Equal(t, 2, cfg.RateLimit.CreateRPS)
	assert.Equal(t, 5, cfg.RateLimit.CreateBurst)
	assert.Equal(t, 10*time.Minute, cfg.RateLimit.IdleTTL)
	assert.Equal(t, 20, cfg.Limits.ListDefaultLimit)
	assert.Equal(t, 100, cfg.Limits.ListMaxLimit)

	// No origin configured means no browser may read a response.
	assert.False(t, cfg.CORS.Enabled())
	assert.Equal(t, []string{"GET", "POST", "OPTIONS"}, cfg.CORS.AllowedMethods)
}

func TestLoadReadsOverrides(t *testing.T) {
	setEnv(t, map[string]string{
		"APP_ENV":            "prod",
		"LOG_LEVEL":          "debug",
		"SERVICE_NAME":       "payload-worker",
		"HTTP_PORT":          "9090",
		"SHUTDOWN_TIMEOUT":   "45s",
		"ALLOWED_MIME_IMAGE": "image/png",
		"MOCK_FAILURE_RATE":  "0",
		"WORKER_CONCURRENCY": "32",
		"TRUSTED_PROXIES":    "10.0.0.0/8,192.168.0.0/16",
		"S3_PUBLIC_ENDPOINT": "localhost:9000",
		"S3_PART_SIZE":       "5242880",
	})

	cfg, err := config.Load()
	require.NoError(t, err)

	assert.Equal(t, config.EnvProd, cfg.App.Env)
	assert.Equal(t, "debug", cfg.App.LogLevel)
	assert.Equal(t, "payload-worker", cfg.App.ServiceName)
	assert.Equal(t, ":9090", cfg.HTTP.Addr())
	assert.Equal(t, 45*time.Second, cfg.HTTP.ShutdownTimeout)
	assert.Equal(t, []string{"image/png"}, cfg.Limits.AllowedMIMEImage)
	assert.Zero(t, cfg.Processor.FailureRate)
	assert.Equal(t, 32, cfg.Worker.Concurrency)
	assert.Equal(t, []string{"10.0.0.0/8", "192.168.0.0/16"}, cfg.HTTP.TrustedProxies)

	// A configured public endpoint wins over the internal one: presigned
	// URLs must resolve for the client, not for the pod that signed them.
	assert.Equal(t, "localhost:9000", cfg.S3.PresignEndpoint())
	assert.Equal(t, int64(5242880), cfg.S3.PartSize)
}

// Rates that fill the scale exactly are legal — every request then carries a
// scenario. The check has to survive the rounding error of adding four decimal
// fractions, which sum to 1.0000000000000002 in binary floating point.
func TestLoadAcceptsScenarioRatesSummingToOne(t *testing.T) {
	setEnv(t, map[string]string{
		"MOCK_FAILURE_RATE": "0.1",
		"MOCK_TIMEOUT_RATE": "0.2",
		"MOCK_SLOW_RATE":    "0.3",
		"MOCK_REJECT_RATE":  "0.4",
	})

	cfg, err := config.Load()
	require.NoError(t, err)
	assert.InDelta(t, 1.0, cfg.Processor.ScenarioRatesSum(), 1e-9)
}

func TestLoadFailsOnMissingRequired(t *testing.T) {
	for name := range requiredEnv() {
		t.Run(name, func(t *testing.T) {
			setEnv(t, map[string]string{name: ""})

			_, err := config.Load()

			require.Error(t, err)
			assert.Contains(t, err.Error(), name)
		})
	}
}

func TestLoadFailsOnMalformedValues(t *testing.T) {
	cases := map[string]map[string]string{
		"non-numeric port":     {"HTTP_PORT": "not-a-number"},
		"non-duration timeout": {"SHUTDOWN_TIMEOUT": "30 seconds"},
		"non-numeric rate":     {"MOCK_FAILURE_RATE": "high"},
		"non-boolean ssl flag": {"S3_USE_SSL": "yes-please"},
	}

	for name, overrides := range cases {
		t.Run(name, func(t *testing.T) {
			setEnv(t, overrides)

			_, err := config.Load()

			require.Error(t, err)
			assert.Contains(t, err.Error(), "config: parse environment")
		})
	}
}

func TestValidateRejectsSemanticErrors(t *testing.T) {
	cases := map[string]struct {
		overrides map[string]string
		wantMsg   string
	}{
		"unknown app env": {
			overrides: map[string]string{"APP_ENV": "staging"},
			wantMsg:   "APP_ENV",
		},
		"unknown log level": {
			overrides: map[string]string{"LOG_LEVEL": "verbose"},
			wantMsg:   "LOG_LEVEL",
		},
		"port out of range": {
			overrides: map[string]string{"HTTP_PORT": "70000"},
			wantMsg:   "HTTP_PORT",
		},
		"worker port out of range": {
			overrides: map[string]string{"WORKER_HTTP_PORT": "0"},
			wantMsg:   "WORKER_HTTP_PORT",
		},
		"zero shutdown timeout": {
			overrides: map[string]string{"SHUTDOWN_TIMEOUT": "0s"},
			wantMsg:   "SHUTDOWN_TIMEOUT",
		},
		"negative upload limit": {
			overrides: map[string]string{"MAX_UPLOAD_BYTES": "-1"},
			wantMsg:   "MAX_UPLOAD_BYTES",
		},
		"text limit above upload limit": {
			overrides: map[string]string{"MAX_TEXT_BYTES": "1073741824"},
			wantMsg:   "MAX_TEXT_BYTES",
		},
		"empty mime whitelist": {
			overrides: map[string]string{"ALLOWED_MIME_VIDEO": " "},
			wantMsg:   "ALLOWED_MIME_VIDEO",
		},
		"burst below rps": {
			overrides: map[string]string{"RATE_LIMIT_RPS": "50"},
			wantMsg:   "RATE_LIMIT_BURST",
		},
		"idle conns above open conns": {
			overrides: map[string]string{"DB_MAX_IDLE_CONNS": "100"},
			wantMsg:   "DB_MAX_IDLE_CONNS",
		},
		"create burst below create rps": {
			overrides: map[string]string{"RATE_LIMIT_CREATE_RPS": "4", "RATE_LIMIT_CREATE_BURST": "2"},
			wantMsg:   "RATE_LIMIT_CREATE_BURST",
		},
		"create limit wider than the global one": {
			overrides: map[string]string{"RATE_LIMIT_CREATE_RPS": "50", "RATE_LIMIT_CREATE_BURST": "50"},
			wantMsg:   "RATE_LIMIT_CREATE_RPS",
		},
		"default page above the maximum": {
			overrides: map[string]string{"LIST_DEFAULT_LIMIT": "500"},
			wantMsg:   "LIST_DEFAULT_LIMIT",
		},
		"readiness timeout beyond the shutdown timeout": {
			overrides: map[string]string{"READYZ_TIMEOUT": "45s"},
			wantMsg:   "READYZ_TIMEOUT",
		},
		"cors origin with a trailing path": {
			overrides: map[string]string{"CORS_ALLOWED_ORIGINS": "https://app.example.com/"},
			wantMsg:   "CORS_ALLOWED_ORIGINS",
		},
		"cors origin without a scheme": {
			overrides: map[string]string{"CORS_ALLOWED_ORIGINS": "app.example.com"},
			wantMsg:   "CORS_ALLOWED_ORIGINS",
		},
		"problem base url without a scheme": {
			overrides: map[string]string{"PROBLEM_BASE_URL": "docs.example.com/errors"},
			wantMsg:   "PROBLEM_BASE_URL",
		},
		"rate above one": {
			overrides: map[string]string{"MOCK_SLOW_RATE": "1.5"},
			wantMsg:   "MOCK_SLOW_RATE",
		},
		"processor url without scheme": {
			overrides: map[string]string{"PROCESSOR_BASE_URL": "wiremock:8080"},
			wantMsg:   "PROCESSOR_BASE_URL",
		},
		"reject rate above one": {
			overrides: map[string]string{"MOCK_REJECT_RATE": "2"},
			wantMsg:   "MOCK_REJECT_RATE",
		},
		// The four rates share a single draw over [0,1), so together they may
		// not claim more of it than there is (docs/adr/0014).
		"scenario rates claiming more than the whole scale": {
			overrides: map[string]string{
				"MOCK_FAILURE_RATE": "0.5",
				"MOCK_TIMEOUT_RATE": "0.3",
				"MOCK_SLOW_RATE":    "0.3",
				"MOCK_REJECT_RATE":  "0.1",
			},
			wantMsg: "must not exceed 1",
		},
		"zero response size limit": {
			overrides: map[string]string{"PROCESSOR_MAX_RESPONSE_BYTES": "0"},
			wantMsg:   "PROCESSOR_MAX_RESPONSE_BYTES",
		},
		"zero connection pool": {
			overrides: map[string]string{"PROCESSOR_MAX_IDLE_CONNS_PER_HOST": "0"},
			wantMsg:   "PROCESSOR_MAX_IDLE_CONNS_PER_HOST",
		},
		"zero max deliver": {
			overrides: map[string]string{"NATS_MAX_DELIVER": "0"},
			wantMsg:   "NATS_MAX_DELIVER",
		},
		"s3 endpoint with scheme": {
			overrides: map[string]string{"S3_ENDPOINT": "http://minio:9000"},
			wantMsg:   "S3_ENDPOINT",
		},
		"s3 endpoint with path": {
			overrides: map[string]string{"S3_ENDPOINT": "minio:9000/payloads"},
			wantMsg:   "S3_ENDPOINT",
		},
		"s3 public endpoint with scheme": {
			overrides: map[string]string{"S3_PUBLIC_ENDPOINT": "https://cdn.example.com"},
			wantMsg:   "S3_PUBLIC_ENDPOINT",
		},
		"part size below the s3 minimum": {
			overrides: map[string]string{"S3_PART_SIZE": "1048576"},
			wantMsg:   "S3_PART_SIZE",
		},
		"empty s3 region": {
			overrides: map[string]string{"S3_REGION": " "},
			wantMsg:   "S3_REGION",
		},
		"part size above the s3 maximum": {
			overrides: map[string]string{"S3_PART_SIZE": "6442450944"},
			wantMsg:   "S3_PART_SIZE",
		},
		"nats url with an http scheme": {
			overrides: map[string]string{"NATS_URL": "http://nats:4222"},
			wantMsg:   "NATS_URL",
		},
		"nats url without a host": {
			overrides: map[string]string{"NATS_URL": "nats://"},
			wantMsg:   "NATS_URL",
		},
		"stream name with a dot": {
			overrides: map[string]string{"NATS_STREAM": "PAY.LOADS"},
			wantMsg:   "NATS_STREAM",
		},
		"consumer name with a wildcard": {
			overrides: map[string]string{"NATS_CONSUMER": "worker-*"},
			wantMsg:   "NATS_CONSUMER",
		},
		"subject prefix with a wildcard": {
			overrides: map[string]string{"NATS_SUBJECT_PREFIX": "payloads.>"},
			wantMsg:   "NATS_SUBJECT_PREFIX",
		},
		"both streams named alike": {
			overrides: map[string]string{"NATS_DLQ_STREAM": "PAYLOADS"},
			wantMsg:   "NATS_DLQ_STREAM",
		},
		"replicas above the jetstream maximum": {
			overrides: map[string]string{"NATS_STREAM_REPLICAS": "7"},
			wantMsg:   "NATS_STREAM_REPLICAS",
		},
		// JetStream refuses a consumer whose backoff table is not shorter
		// than max_deliver, so the config has to catch it before the broker.
		"backoff table as long as max deliver": {
			overrides: map[string]string{"NATS_BACKOFF": "5s,15s,60s,300s,600s"},
			wantMsg:   "NATS_BACKOFF",
		},
		"backoff entry of zero": {
			overrides: map[string]string{"NATS_BACKOFF": "5s,0s,60s"},
			wantMsg:   "NATS_BACKOFF",
		},
		"dedup window outliving the stream": {
			overrides: map[string]string{"NATS_DEDUP_WINDOW": "48h"},
			wantMsg:   "NATS_DEDUP_WINDOW",
		},
		// A heartbeat that cannot fit twice into the effective ack window
		// loses the delivery to a single missed beat.
		"heartbeat too close to the effective ack wait": {
			overrides: map[string]string{"NATS_HEARTBEAT_INTERVAL": "3s"},
			wantMsg:   "NATS_HEARTBEAT_INTERVAL",
		},
		// Without a backoff table the configured ack wait is the real one,
		// and a 2s heartbeat is fine against it — the failure has to come
		// from the table, not from NATS_ACK_WAIT.
		"heartbeat measured against the backoff table, not ack wait": {
			overrides: map[string]string{
				"NATS_ACK_WAIT":           "120s",
				"NATS_BACKOFF":            "1s,15s",
				"NATS_HEARTBEAT_INTERVAL": "2s",
			},
			wantMsg: "NATS_HEARTBEAT_INTERVAL",
		},
		"zero max ack pending": {
			overrides: map[string]string{"NATS_MAX_ACK_PENDING": "0"},
			wantMsg:   "NATS_MAX_ACK_PENDING",
		},
		"zero connect timeout": {
			overrides: map[string]string{"NATS_CONNECT_TIMEOUT": "0s"},
			wantMsg:   "NATS_CONNECT_TIMEOUT",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			setEnv(t, tc.overrides)

			_, err := config.Load()

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantMsg)
		})
	}
}

// Validate reports every problem at once, so one restart diagnoses them all.
func TestValidateReportsAllProblemsAtOnce(t *testing.T) {
	setEnv(t, map[string]string{
		"APP_ENV":   "staging",
		"LOG_LEVEL": "verbose",
		"HTTP_PORT": "70000",
	})

	_, err := config.Load()

	require.Error(t, err)
	assert.Contains(t, err.Error(), "APP_ENV")
	assert.Contains(t, err.Error(), "LOG_LEVEL")
	assert.Contains(t, err.Error(), "HTTP_PORT")
}
