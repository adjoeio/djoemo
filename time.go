package djoemo

import (
	"encoding/json"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	TimeFormatStandard = "2006-01-02T15:04:05.000Z07:00"
	RFC3339Milli       = "2006-01-02T15:04:05.999Z07:00"
	MonthFormat        = "2006-01"
	DayFormat          = "2006-01-02"
	DayHourFormat      = "2006-01-02 15"
	TenYears           = time.Hour * 24 * 365 * 10
)

type DjoemoTime struct{ time.Time }

var Now = func() DjoemoTime { return DjoemoTime{Time: time.Now().Round(0)} }

func Date(year int, month time.Month, day, hour, minute, sec, nsec int, loc *time.Location) DjoemoTime {
	return DjoemoTime{Time: time.Date(year, month, day, hour, minute, sec, nsec, loc)}
}

func (dt DjoemoTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(dt.Format(TimeFormatStandard))
}

func (dt *DjoemoTime) UnmarshalJSON(p []byte) error {
	var text string
	if err := json.Unmarshal(p, &text); err != nil {
		return err
	}
	t, err := time.Parse(TimeFormatStandard, text)
	if err != nil {
		return err
	}
	dt.Time = t
	return nil
}

func (dt *DjoemoTime) MarshalDynamoDBAttributeValue() (types.AttributeValue, error) {
	var nanos int64
	if dt != nil {
		nanos = dt.UnixNano()
		if nanos < 0 {
			nanos = 0
		}
	}
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(nanos, 10)}, nil
}

func (dt *DjoemoTime) UnmarshalDynamoDBAttributeValue(av types.AttributeValue) error {
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return nil
	}
	nanos, err := strconv.ParseInt(n.Value, 10, 64)
	if err != nil {
		return err
	}
	if nanos <= 0 {
		dt.Time = time.Time{}
		return nil
	}
	dt.Time = time.Unix(0, nanos).UTC().Round(0)
	return nil
}
