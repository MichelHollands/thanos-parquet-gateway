// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package convert

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
)

// ConversionStatus represents the status of a conversion job
type ConversionStatus int

const (
	StatusConversionStart      ConversionStatus = 0
	StatusDownloadingBlocks    ConversionStatus = 1
	StatusConversionInProgress ConversionStatus = 2
	StatusConversionSuccess    ConversionStatus = 3
	StatusConversionFailed     ConversionStatus = 4
)

func (s ConversionStatus) String() string {
	switch s {
	case StatusConversionStart:
		return "conversion_start"
	case StatusDownloadingBlocks:
		return "downloading_blocks"
	case StatusConversionInProgress:
		return "conversion_in_progress"
	case StatusConversionSuccess:
		return "conversion_success"
	case StatusConversionFailed:
		return "conversion_failed"
	default:
		return "unknown"
	}
}

// ConversionTracker manages the lifecycle of conversion job metrics
type ConversionTracker struct {
	date      util.Date
	startTime time.Time
	status    ConversionStatus
	metricTTL time.Duration
}

// NewConversionTracker creates a new tracker for a conversion job
func NewConversionTracker(date util.Date, metricTTL time.Duration) *ConversionTracker {
	tracker := &ConversionTracker{
		date:      date,
		startTime: time.Now(),
		status:    StatusConversionStart,
		metricTTL: metricTTL,
	}
	return tracker
}

// setStatus sets the conversion status, ensuring all states are reported.
func (ct *ConversionTracker) setStatus(s ConversionStatus) {
	dateStr := ct.date.String()

	statuses := []ConversionStatus{StatusConversionStart, StatusDownloadingBlocks, StatusConversionInProgress, StatusConversionSuccess, StatusConversionFailed}
	for _, status := range statuses {
		value := 0
		if status == s {
			value = 1
		}
		conversionStatus.With(prometheus.Labels{
			"date":   dateStr,
			"status": status.String(),
		}).Set(float64(value))
	}
}

// cleanup removes the status metrics for the conversion after the TTL.
func (ct *ConversionTracker) cleanup() {
	if ct.metricTTL == 0 {
		return
	}

	time.AfterFunc(ct.metricTTL, func() {
		dateStr := ct.date.String()
		statuses := []ConversionStatus{StatusDownloadingBlocks, StatusConversionInProgress, StatusConversionSuccess, StatusConversionFailed}
		for _, status := range statuses {
			conversionStatus.Delete(prometheus.Labels{
				"date":   dateStr,
				"status": status.String(),
			})
			conversionEndTime.Delete(prometheus.Labels{
				"date":   dateStr,
				"status": status.String(),
			})
			conversionDuration.Delete(prometheus.Labels{
				"date":   dateStr,
				"status": status.String(),
			})
		}
		for _, error_type := range []string{"context_canceled", "timeout", "tsdb_error", "index_error", "chunk_error", "shard_error", "metadata_error", "storage_error", "conversion_error", "unknown"} {
			conversionErrors.Delete(prometheus.Labels{
				"date":       dateStr,
				"error_type": error_type,
			})
		}
		activeConversions.Delete(prometheus.Labels{
			"date": dateStr,
		})
		conversionStartTime.Delete(prometheus.Labels{
			"date": dateStr,
		})

	})
}

// MarkConversionStart sets the conversion status to start
func (ct *ConversionTracker) MarkConversionStart() {
	ct.setStatus(StatusConversionStart)
}

// MarkDownloadingBlocks sets the conversion status to downloading blocks
func (ct *ConversionTracker) MarkDownloadingBlocks() {
	ct.setStatus(StatusDownloadingBlocks)
	conversionStartTime.With(prometheus.Labels{
		"date": ct.date.String(),
	}).SetToCurrentTime()
	activeConversions.With(prometheus.Labels{
		"date": ct.date.String(),
	}).Inc()
}

// MarkConversionInProgress sets the conversion status to in progress
func (ct *ConversionTracker) MarkConversionInProgress() {
	ct.setStatus(StatusConversionInProgress)
}

// MarkConversionSuccess marks the conversion as successful
func (ct *ConversionTracker) MarkConversionSuccess() {
	duration := time.Since(ct.startTime).Seconds()

	ct.setStatus(StatusConversionSuccess)
	defer ct.cleanup()

	conversionEndTime.With(prometheus.Labels{
		"date":   ct.date.String(),
		"status": StatusConversionSuccess.String(),
	}).SetToCurrentTime()
	conversionDuration.With(prometheus.Labels{
		"date":   ct.date.String(),
		"status": StatusConversionSuccess.String(),
	}).Observe(duration)

	activeConversions.With(prometheus.Labels{
		"date": ct.date.String(),
	}).Dec()

	lastSuccessfulConvertTime.SetToCurrentTime()
}

// MarkConversionFailed marks the conversion as failed
func (ct *ConversionTracker) MarkConversionFailed(errorType string) {
	duration := time.Since(ct.startTime).Seconds()

	ct.setStatus(StatusConversionFailed)
	defer ct.cleanup()

	conversionEndTime.With(prometheus.Labels{
		"date":   ct.date.String(),
		"status": StatusConversionFailed.String(),
	}).SetToCurrentTime()
	conversionDuration.With(prometheus.Labels{
		"date":   ct.date.String(),
		"status": StatusConversionFailed.String(),
	}).Observe(duration)
	conversionErrors.With(prometheus.Labels{
		"date":       ct.date.String(),
		"error_type": errorType,
	}).Inc()

	activeConversions.With(prometheus.Labels{}).Dec()
}

func (ct *ConversionTracker) MarkConversionEnd(err error) {
	if err != nil {
		errorType := "unknown"
		if errors.Is(err, context.Canceled) {
			errorType = "context_canceled"
		} else if errors.Is(err, context.DeadlineExceeded) {
			errorType = "timeout"
		} else {
			// Try to categorize the error based on the message
			errMsg := err.Error()
			switch {
			case strings.Contains(errMsg, "context canceled"):
				errorType = "context_canceled"
			case strings.Contains(errMsg, "deadline exceeded"):
				errorType = "timeout"
			case strings.Contains(errMsg, "tsdb"):
				errorType = "tsdb_error"
			case strings.Contains(errMsg, "index"):
				errorType = "index_error"
			case strings.Contains(errMsg, "chunk"):
				errorType = "chunk_error"
			case strings.Contains(errMsg, "shard"):
				errorType = "shard_error"
			case strings.Contains(errMsg, "meta"):
				errorType = "metadata_error"
			case strings.Contains(errMsg, "bucket"):
				errorType = "storage_error"
			case strings.Contains(errMsg, "unknown"):
				errorType = "unknown"
			default:
				errorType = "conversion_error"
			}
		}
		ct.MarkConversionFailed(errorType)
	} else {
		ct.MarkConversionSuccess()
	}
	defer ct.cleanup()
}

var (
	lastSuccessfulConvertTime = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "last_successful_convert_time_unix_seconds",
		Help: "The timestamp the last conversion ran successfully.",
	})

	conversionStatus = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "thanos_parquet_conversion_status",
		Help: "Status of TSDB to Parquet conversion jobs. 1 for active status, 0 for others.",
	}, []string{
		"date",   // Date being converted (YYYY-MM-DD format)
		"status", // Status string for readability
	})

	conversionStartTime = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "thanos_parquet_conversion_start_time_unix_seconds",
		Help: "Start time of conversion jobs in Unix seconds",
	}, []string{
		"date",
	})

	activeConversions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "thanos_parquet_active_conversions",
		Help: "Number of currently active conversion jobs",
	}, []string{
		"date",
	})

	conversionEndTime = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "thanos_parquet_conversion_end_time_unix_seconds",
		Help: "End time of conversion jobs in Unix seconds",
	}, []string{
		"date",
		"status",
	})

	conversionDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "thanos_parquet_conversion_duration_seconds",
		Help:    "Duration of TSDB to Parquet conversion jobs",
		Buckets: prometheus.ExponentialBuckets(1, 2, 15), // 1s to ~9h
	}, []string{
		"date",
		"status",
	})

	conversionErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "thanos_parquet_conversion_errors_total",
		Help: "Total number of conversion errors by type",
	}, []string{
		"date",
		"error_type",
	})
)

func RegisterMetrics(reg prometheus.Registerer) error {
	lastSuccessfulConvertTime.Set(0)

	return errors.Join(
		reg.Register(lastSuccessfulConvertTime),
		reg.Register(conversionStatus),
		reg.Register(conversionDuration),
		reg.Register(conversionStartTime),
		reg.Register(conversionEndTime),
		reg.Register(activeConversions),
		reg.Register(conversionErrors),
	)
}
