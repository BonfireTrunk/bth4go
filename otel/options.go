package bthotel

import (
	"fmt"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"go.opentelemetry.io/otel/attribute"
)

const (
	// DefaultPrefix is the default metric name prefix, matching bth4j-micrometer
	// so existing dashboards and alerts carry over without renaming.
	DefaultPrefix = "bth4j"

	// DefaultCacheTTL is how long BindAdmin caches AdminOps.Counts snapshots by default.
	DefaultCacheTTL = 15 * time.Second
)

// ObserverOption configures a TaskObserver created with NewTaskObserver.
type ObserverOption interface {
	applyObserver(*observerConfig)
}

// MetricsOption configures runner or admin gauges registered with BindRunner or BindAdmin.
type MetricsOption interface {
	applyMetrics(*metricsConfig)
}

// Option applies to NewTaskObserver, BindRunner, and BindAdmin.
type Option interface {
	ObserverOption
	MetricsOption
}

type observerConfig struct {
	prefix string
	attrs  []attribute.KeyValue
	err    error
}

func defaultObserverConfig() observerConfig {
	return observerConfig{
		prefix: DefaultPrefix,
	}
}

func (c *observerConfig) setErr(err error) {
	if c.err == nil && err != nil {
		c.err = err
	}
}

type metricsConfig struct {
	prefix   string
	attrs    []attribute.KeyValue
	cacheTTL time.Duration
	clock    bth.Clock
	err      error
}

func defaultMetricsConfig() metricsConfig {
	return metricsConfig{
		prefix:   DefaultPrefix,
		cacheTTL: DefaultCacheTTL,
		clock:    bth.SystemClock(),
	}
}

func (c *metricsConfig) setErr(err error) {
	if c.err == nil && err != nil {
		c.err = err
	}
}

type prefixOption struct {
	prefix string
}

func (o prefixOption) applyObserver(c *observerConfig) {
	p, err := validatePrefix(o.prefix)
	if err != nil {
		c.setErr(err)
		return
	}
	c.prefix = p
}

func (o prefixOption) applyMetrics(c *metricsConfig) {
	p, err := validatePrefix(o.prefix)
	if err != nil {
		c.setErr(err)
		return
	}
	c.prefix = p
}

// WithPrefix sets the metric name prefix (defaults to DefaultPrefix, "bth4j").
// The prefix must be non-blank, contain no whitespace, and neither start nor end with a dot.
func WithPrefix(prefix string) Option {
	return prefixOption{prefix: prefix}
}

type attributesOption struct {
	attrs []attribute.KeyValue
}

func (o attributesOption) applyObserver(c *observerConfig) {
	c.attrs = append(c.attrs, o.attrs...)
}

func (o attributesOption) applyMetrics(c *metricsConfig) {
	c.attrs = append(c.attrs, o.attrs...)
}

// WithAttributes appends common attributes to every measurement recorded by the observer or gauges.
// Invalid key-value pairs (such as empty keys) are ignored.
func WithAttributes(attrs ...attribute.KeyValue) Option {
	valid := make([]attribute.KeyValue, 0, len(attrs))
	for _, kv := range attrs {
		if kv.Valid() {
			valid = append(valid, kv)
		}
	}
	return attributesOption{attrs: valid}
}

type metricsOptionFunc func(*metricsConfig)

func (f metricsOptionFunc) applyMetrics(c *metricsConfig) { f(c) }

// WithCacheTTL sets how long BindAdmin caches AdminOps.Counts snapshots (defaults to DefaultCacheTTL).
// A duration of 0 disables caching and queries the store on every collection cycle.
// Negative durations are rejected with bth.ErrConfiguration.
func WithCacheTTL(ttl time.Duration) MetricsOption {
	return metricsOptionFunc(func(c *metricsConfig) {
		if ttl < 0 {
			c.setErr(fmt.Errorf("%w: cacheTTL cannot be negative", bth.ErrConfiguration))
			return
		}
		c.cacheTTL = ttl
	})
}

// WithClock sets the clock used by BindAdmin for cache expiration and counts age tracking
// (defaults to bth.SystemClock()).
func WithClock(clock bth.Clock) MetricsOption {
	return metricsOptionFunc(func(c *metricsConfig) {
		if clock == nil {
			c.setErr(fmt.Errorf("%w: clock cannot be nil", bth.ErrConfiguration))
			return
		}
		c.clock = clock
	})
}

func validatePrefix(prefix string) (string, error) {
	if strings.TrimSpace(prefix) == "" {
		return "", fmt.Errorf("%w: prefix cannot be blank", bth.ErrConfiguration)
	}
	if strings.HasPrefix(prefix, ".") || strings.HasSuffix(prefix, ".") || strings.ContainsAny(prefix, " \t\n\r") {
		return "", fmt.Errorf("%w: prefix %q cannot start or end with a dot or contain whitespace", bth.ErrConfiguration, prefix)
	}
	return prefix, nil
}

func metricName(prefix, suffix string) string {
	return prefix + "." + suffix
}
