package holder

import (
	"encoding/json"
	"math"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/engine"
)

// appendJSON writes e as encoding/json writes it, byte for byte, without reflection: a rated record is made for
// every charge. Values it does not write itself (a string that needs escaping, a time outside years 0-9999, balance
// factors, cost details beyond the ones keepRecord sets) it hands to encoding/json.
func (e *ratedEvent) appendJSON(b []byte) ([]byte, error) {
	b = append(b, `{"Account":`...)
	b = appendJSONString(b, e.Account)
	b = append(b, `,"AnswerTime":`...)
	b, err := appendJSONTime(b, e.AnswerTime)
	if err != nil {
		return nil, err
	}
	b = append(b, `,"CGRID":`...)
	b = appendJSONString(b, e.CGRID)
	b = append(b, `,"Category":`...)
	b = appendJSONString(b, e.Category)
	b = append(b, `,"Cost":`...)
	if b, err = appendJSONFloat(b, e.Cost); err != nil {
		return nil, err
	}
	b = append(b, `,"CostDetails":`...)
	if b, err = appendEventCost(b, e.CostDetails); err != nil {
		return nil, err
	}
	b = append(b, `,"CostSource":`...)
	b = appendJSONString(b, e.CostSource)
	b = append(b, `,"Destination":`...)
	b = appendJSONString(b, e.Destination)
	b = append(b, `,"OriginHost":`...)
	b = appendJSONString(b, e.OriginHost)
	b = append(b, `,"OriginID":`...)
	b = appendJSONString(b, e.OriginID)
	b = append(b, `,"RequestType":`...)
	b = appendJSONString(b, e.RequestType)
	b = append(b, `,"RunID":`...)
	b = appendJSONString(b, e.RunID)
	b = append(b, `,"SetupTime":`...)
	if b, err = appendJSONTime(b, e.SetupTime); err != nil {
		return nil, err
	}
	b = append(b, `,"Subject":`...)
	b = appendJSONString(b, e.Subject)
	b = append(b, `,"Tenant":`...)
	b = appendJSONString(b, e.Tenant)
	b = append(b, `,"ToR":`...)
	b = appendJSONString(b, e.ToR)
	b = append(b, `,"Usage":`...)
	b = strconv.AppendInt(b, int64(e.Usage), 10)
	return append(b, '}'), nil
}

func appendEventCost(b []byte, ec *engine.EventCost) ([]byte, error) {
	if ec == nil {
		return append(b, "null"...), nil
	}
	if ec.Charges != nil || ec.Rating != nil || ec.Accounting != nil || ec.RatingFilters != nil || ec.Rates != nil ||
		ec.Timings != nil {
		return appendMarshalled(b, ec)
	}
	b = append(b, `{"CGRID":`...)
	b = appendJSONString(b, ec.CGRID)
	b = append(b, `,"RunID":`...)
	b = appendJSONString(b, ec.RunID)
	b = append(b, `,"StartTime":`...)
	b, err := appendJSONTime(b, ec.StartTime)
	if err != nil {
		return nil, err
	}
	b = append(b, `,"Usage":`...)
	if ec.Usage == nil {
		b = append(b, "null"...)
	} else {
		b = strconv.AppendInt(b, int64(*ec.Usage), 10)
	}
	b = append(b, `,"Cost":`...)
	if ec.Cost == nil {
		b = append(b, "null"...)
	} else if b, err = appendJSONFloat(b, *ec.Cost); err != nil {
		return nil, err
	}
	b = append(b, `,"Charges":null,"AccountSummary":`...)
	if b, err = appendAccountSummary(b, ec.AccountSummary); err != nil {
		return nil, err
	}
	return append(b, `,"Rating":null,"Accounting":null,"RatingFilters":null,"Rates":null,"Timings":null}`...), nil
}

func appendAccountSummary(b []byte, s *engine.AccountSummary) ([]byte, error) {
	if s == nil {
		return append(b, "null"...), nil
	}
	b = append(b, `{"Tenant":`...)
	b = appendJSONString(b, s.Tenant)
	b = append(b, `,"AccountID":`...)
	b = appendJSONString(b, s.AccountID)
	b = append(b, `,"BalanceSummaries":`...)
	if s.BalanceSummaries == nil {
		b = append(b, "null"...)
	} else {
		b = append(b, '[')
		for i, bs := range s.BalanceSummaries {
			if i > 0 {
				b = append(b, ',')
			}
			var err error
			if b, err = appendBalanceSummary(b, bs); err != nil {
				return nil, err
			}
		}
		b = append(b, ']')
	}
	b = append(b, `,"AllowNegative":`...)
	b = strconv.AppendBool(b, s.AllowNegative)
	b = append(b, `,"Disabled":`...)
	b = strconv.AppendBool(b, s.Disabled)
	return append(b, '}'), nil
}

func appendBalanceSummary(b []byte, s *engine.BalanceSummary) ([]byte, error) {
	if s == nil {
		return append(b, "null"...), nil
	}
	b = append(b, `{"UUID":`...)
	b = appendJSONString(b, s.UUID)
	b = append(b, `,"ID":`...)
	b = appendJSONString(b, s.ID)
	b = append(b, `,"Type":`...)
	b = appendJSONString(b, s.Type)
	b = append(b, `,"Initial":`...)
	b, err := appendJSONFloat(b, s.Initial)
	if err != nil {
		return nil, err
	}
	b = append(b, `,"Value":`...)
	if b, err = appendJSONFloat(b, s.Value); err != nil {
		return nil, err
	}
	if s.Weight != 0 {
		b = append(b, `,"Weight":`...)
		if b, err = appendJSONFloat(b, s.Weight); err != nil {
			return nil, err
		}
	}
	b = append(b, `,"Disabled":`...)
	b = strconv.AppendBool(b, s.Disabled)
	if len(s.Factors) != 0 {
		b = append(b, `,"Factors":`...)
		if b, err = appendMarshalled(b, s.Factors); err != nil {
			return nil, err
		}
	}
	if s.Expires != nil {
		b = append(b, `,"Expires":`...)
		if b, err = appendJSONTime(b, *s.Expires); err != nil {
			return nil, err
		}
	}
	return append(b, '}'), nil
}

func appendMarshalled(b []byte, v any) ([]byte, error) {
	m, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return append(b, m...), nil
}

// appendJSONString writes s quoted; a string with anything encoding/json escapes goes to encoding/json.
func appendJSONString(b []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			m, _ := json.Marshal(s) // a string always encodes
			return append(b, m...)
		}
	}
	b = append(b, '"')
	b = append(b, s...)
	return append(b, '"')
}

// appendJSONTime writes t as time.Time.MarshalJSON does: RFC 3339 with nanoseconds, quoted.
func appendJSONTime(b []byte, t time.Time) ([]byte, error) {
	if y := t.Year(); y < 0 || y > 9999 {
		return appendMarshalled(b, t)
	}
	b = append(b, '"')
	b = t.AppendFormat(b, time.RFC3339Nano)
	return append(b, '"'), nil
}

// appendJSONFloat writes f as encoding/json writes a float64: like ES6, 'e' only below 1e-6 or from 1e21, with a
// one-digit negative exponent not padded.
func appendJSONFloat(b []byte, f float64) ([]byte, error) {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return appendMarshalled(b, f) // its error
	}
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		if n := len(b); n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b, nil
}
