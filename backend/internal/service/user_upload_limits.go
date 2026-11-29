package service

import (
	"math"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// UserLimitUpdates overwrites only the supplied limits in one database update.
type UserLimitUpdates struct {
	Concurrency       *int `json:"concurrency" binding:"omitempty,min=0"`
	RPMLimit          *int `json:"rpm_limit" binding:"omitempty,min=0"`
	RequestUploadMbps *int `json:"request_upload_mbps" binding:"omitempty,min=1,max=2147483647"`
	UserUploadMbps    *int `json:"user_upload_mbps" binding:"omitempty,min=1,max=2147483647"`
}

const DefaultUploadMbps = 2

var ErrInvalidUploadMbps = infraerrors.BadRequest("INVALID_UPLOAD_MBPS", "upload rate must be a positive whole number of Mbps within the supported range")
var ErrUploadRateOverflow = infraerrors.BadRequest("UPLOAD_RATE_OVERFLOW", "redeeming this code would exceed the maximum upload rate")

func EffectiveUploadMbps(value int) int {
	if value == 0 {
		return DefaultUploadMbps
	}
	return value
}

func initialUploadMbps(value *int) int {
	if value == nil {
		return DefaultUploadMbps
	}
	return *value
}

func validateUploadRates(values ...*int) error {
	for _, value := range values {
		if value != nil && (*value < 1 || *value > math.MaxInt32) {
			return ErrInvalidUploadMbps
		}
	}
	return nil
}

func validateUploadRedeemValue(codeType string, value float64) error {
	if codeType == RedeemTypeRequestUpload || codeType == RedeemTypeUserUpload {
		if !(value >= 1 && value <= math.MaxInt32 && value == math.Trunc(value)) {
			return ErrInvalidUploadMbps
		}
	}
	return nil
}
